"""Immutable research inputs. This module has no trading or network capabilities."""
from __future__ import annotations

import copy
import json
from decimal import Decimal, InvalidOperation
from pathlib import Path

SCOPE = 'front_entry_opt_v1_1'
POLICIES = ('LEGACY', 'QUALITY_PRICE', 'QUALITY_PRICE_FLOW')
TEMPLATE = Path(__file__).resolve().parents[1] / 'configs/research/front_entry_opt_v1_1.json'


def number(value):
    if value is None or isinstance(value, bool):
        return None
    try:
        out = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return out if out.is_finite() else None


def decimal_text(value):
    return format(value.normalize(), 'f') if value is not None else None


def canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(',', ':'),
                      ensure_ascii=False, allow_nan=False).encode('utf-8')


def freeze_inputs(rows: list[dict], cutoff_seq: int) -> bytes:
    if type(cutoff_seq) is not int or cutoff_seq < 0:
        raise ValueError('invalid cutoff')
    selected = [r for r in rows if r['ingest_seq'] <= cutoff_seq]
    if len({r['run_epoch'] for r in selected}) > 1:
        raise ValueError('mixed run epochs')
    seqs = [r['ingest_seq'] for r in selected]
    if any(type(s) is not int or s < 1 for s in seqs) or len(set(seqs)) != len(seqs):
        raise ValueError('duplicate or invalid input sequence')
    return canonical(sorted(selected, key=lambda r: r['ingest_seq']))


def compile_config(raw: dict, phase: str) -> dict:
    template = json.loads(TEMPLATE.read_text(encoding='utf-8'))

    def check_shape(value, expected, path='config'):
        if isinstance(expected, dict):
            if not isinstance(value, dict) or set(value) != set(expected):
                raise ValueError(f'unknown or missing fields: {path}')
            for key in expected:
                check_shape(value[key], expected[key], path + '.' + key)
    check_shape(raw, template)
    locked = ['schema', 'scope_id', 'strategy_id', 'mode', 'live_enabled',
              'entry_scope', 'activation', 'universe', 'continuation_evidence_audit']
    if any(raw[key] != template[key] for key in locked):
        raise ValueError('research config cannot activate or expand trading')
    if raw['retest']['allow_live'] is not False or raw['retest']['role'] != 'formation_observe_only':
        raise ValueError('retest cannot activate trading')
    if phase not in ('semantic_only', 'diagnostic'):
        raise ValueError('unknown research phase')
    cf = raw['confirmation_filter']
    for key in ('max_push_ratio', 'min_reclaim_ratio', 'min_sell_ratio'):
        value = number(cf[key])
        if value is None or not 0 < value <= 1:
            raise ValueError('invalid ratio: ' + key)
    for key in ('feature_ttl_ms', 'quote_ttl_ms', 'feature_bar_ms', 'reaction_window_ms'):
        if type(cf[key]) is not int or cf[key] <= 0:
            raise ValueError('invalid duration: ' + key)
    if cf['reaction_window_ms'] % cf['feature_bar_ms']:
        raise ValueError('reaction window must contain whole bars')
    if cf['min_recent_sell_usdt'] is not None:
        value = number(cf['min_recent_sell_usdt'])
        if value is None or value <= 0:
            raise ValueError('invalid minimum sell amount')
    if phase == 'diagnostic':
        required = ['nominal_usdt', 'fee_profile', 'funding_profile', 'latency_profile',
                    'residual_slippage_profile', 'missing_budget', 'liquidity_budget', 'split',
                    'legacy_evidence_grade']
        if any(raw['evaluation'][key] is None for key in required):
            raise ValueError('diagnostic needs measured costs, source grade and registered split')
        if any(value is None for value in raw['frozen_legacy'].values()) or cf['min_recent_sell_usdt'] is None:
            raise ValueError('diagnostic needs full frozen identity and minimum sell amount')
    return copy.deepcopy(raw)
