"""Archive research tracks only after a fresh, successful full-account check.

An absent position proves current flatness, not an exit time, price or profit.
Archive the entire track without manufacturing an exit event or P&L label.
"""
import asyncio
import copy
import hashlib
import json
import os
import time
from pathlib import Path


def publish_account_snapshot(state, positions):
    """Called only with a successful, unfiltered fetch_positions response."""
    if state is not None:
        state.research_account_snapshot = dict(ts_s=time.time(), symbols=sorted({
            p['symbol'] for p in positions
            if p.get('symbol') and abs(float(p.get('contracts') or 0)) > 0}))


def write_archive(directory, track, proof_ts):
    payload = dict(schema='inactive_live_path_v1',
                   reason='exchange_flat_at_verified_snapshot',
                   verified_position_ts_s=proof_ts, exit_time_known=False,
                   track=track)
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode()
    target = Path(directory) / (hashlib.sha256(encoded).hexdigest() + '.json')
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix('.json.tmp')
    with temporary.open('wb') as file:
        file.write(encoded)
        file.flush()
        os.fsync(file.fileno())
    os.replace(temporary, target)


async def archive_inactive_paths(state, directory, *, now=None):
    now = time.time() if now is None else now
    proof = getattr(state, 'research_account_snapshot', None) or {}
    proof_ts = float(proof.get('ts_s') or 0)
    if not getattr(state, 'position_sync_ok', False) or not 0 <= now-proof_ts <= 60:
        state.research_path_archival = dict(state='pending_account_verification', archived_count=0)
        return []
    oms = getattr(state, 'oms', None)
    if oms is not None:
        health = oms.metrics()
        if any(health.get(k) for k in ('unresolved', 'active_blocker_count', 'pending_fill_adoptions')):
            return []
    account_symbols = set(proof.get('symbols') or [])
    paths = getattr(state, 'live_micro_paths', None) or {}
    archived = []
    for cid, track in list(paths.items()):
        if not isinstance(track, dict):
            continue
        symbol = track.get('symbol')
        if (symbol in account_symbols or symbol in (getattr(state, 'positions', None) or {})
                or symbol in (getattr(state, 'pending_open_symbols', None) or set())
                or now-float(track.get('opened_at') or now) < 3660):
            continue
        # Recheck after I/O: new entries/exits may have replaced or changed the track.
        frozen = copy.deepcopy(track)
        try:
            await asyncio.to_thread(write_archive, directory, frozen, proof_ts)
        except Exception as exc:
            state.research_path_archival = dict(state='error', last_error=type(exc).__name__)
            raise
        latest = getattr(state, 'research_account_snapshot', None) or proof
        if (getattr(state, 'position_sync_ok', False)
                and paths.get(cid) is track and track == frozen
                and symbol not in set(latest.get('symbols') or [])
                and symbol not in (getattr(state, 'positions', None) or {})
                and symbol not in (getattr(state, 'pending_open_symbols', None) or set())):
            paths.pop(cid)
            archived.append(cid)
    previous = getattr(state, 'research_path_archival', None) or {}
    state.research_path_archival = dict(state='verified', archived_count=len(archived) + previous.get('archived_count', 0),
        verified_position_ts_s=proof_ts, exit_labels_created=0)
    return archived
