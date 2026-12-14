"""On-demand research album files, independent of the five-second heartbeat."""
import json
import os
import time
from pathlib import Path

BODY_KEYS = frozenset({'positions', 'recent_opens', 'recent_closes', 'recent_reject_outcomes'})
ALBUM_FILE = 'live_micro_album.json'
REQUEST_FILE = 'live_micro_album.request'


def album_summary(album):
    return dict({k: v for k, v in album.items() if k not in BODY_KEYS}, storage='separate_v1')


def request_album(directory):
    # Demand only; no exchange, database or trading access in the dashboard.
    Path(directory, REQUEST_FILE).touch()


def album_requested(directory, *, now=None, max_age_s=180):
    try:
        age = (time.time() if now is None else now) - Path(directory, REQUEST_FILE).stat().st_mtime
        return 0 <= age <= max_age_s
    except OSError:
        return False


def read_album(directory):
    try:
        with Path(directory, ALBUM_FILE).open() as file:
            value = json.load(file)
        return value if isinstance(value, dict) else None
    except (OSError, ValueError):
        return None


def write_album(directory, album):
    target = Path(directory, ALBUM_FILE)
    temporary = target.with_suffix('.json.tmp')
    with temporary.open('w') as file:
        json.dump(album, file, ensure_ascii=False, default=str)
    os.replace(temporary, target)
