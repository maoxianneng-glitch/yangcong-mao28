import copy
import json
import unittest
from pathlib import Path

from core.entry_opt_contract import compile_config, freeze_inputs


class ContractTests(unittest.TestCase):
    def setUp(self):
        self.raw = json.loads(Path('configs/research/front_entry_opt_v1_1.json').read_text())

    def test_only_observation_and_original_scope_are_accepted(self):
        compile_config(self.raw, 'semantic_only')
        for path, value in [(('live_enabled',), True), (('mode',), 'block'),
                            (('entry_scope', 'allow_new_early_entries'), True),
                            (('activation', 'active_policy'), 'FAST_PRICE')]:
            raw = copy.deepcopy(self.raw)
            target = raw
            for key in path[:-1]:
                target = target[key]
            target[path[-1]] = value
            with self.assertRaises(ValueError):
                compile_config(raw, 'semantic_only')

    def test_missing_measurements_and_unknown_keys_are_rejected(self):
        with self.assertRaises(ValueError):
            compile_config(self.raw, 'diagnostic')
        self.raw['confirmation_filter']['misspelled'] = 1
        with self.assertRaises(ValueError):
            compile_config(self.raw, 'semantic_only')

    def test_nonfinite_and_out_of_range_seeds_rejected(self):
        for bad in ['NaN', 'Infinity', '-0.1', '1.1']:
            self.raw['confirmation_filter']['max_push_ratio'] = bad
            with self.assertRaises(ValueError):
                compile_config(self.raw, 'semantic_only')

    def test_cutoff_is_immutable_and_epoch_conflicts_rejected(self):
        rows = [dict(run_epoch='r', ingest_seq=1, payload={'bid': '100'}),
                dict(run_epoch='r', ingest_seq=2, payload={'bid': '110'})]
        frozen = freeze_inputs(rows, 1)
        rows[0]['payload']['bid'] = '1'
        self.assertEqual(json.loads(frozen)[0]['payload']['bid'], '100')
        self.assertEqual(len(json.loads(frozen)), 1)
        rows[1]['run_epoch'] = 'other'
        with self.assertRaises(ValueError):
            freeze_inputs(rows, 2)
        with self.assertRaises(ValueError):
            freeze_inputs([rows[0], rows[0]], 1)
