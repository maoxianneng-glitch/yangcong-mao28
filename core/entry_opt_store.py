"""Independent bounded audit writer. It cannot access the trading database."""
from __future__ import annotations

import hashlib
from contextlib import closing
import queue
import sqlite3
import threading
import time
from pathlib import Path

from core.entry_opt_contract import canonical


def append_observation(db_path, row):
    raw = canonical(row)
    digest = hashlib.sha256(raw).hexdigest()
    key = str(row['record_id'])
    with closing(sqlite3.connect(db_path, timeout=1)) as conn, conn:
        conn.execute('CREATE TABLE IF NOT EXISTS observations '
                     '(record_id TEXT PRIMARY KEY, digest TEXT NOT NULL, payload BLOB NOT NULL)')
        old = conn.execute('SELECT digest FROM observations WHERE record_id=?', (key,)).fetchone()
        if old and old[0] != digest:
            raise ValueError('immutable observation identity conflict')
        conn.execute('INSERT OR IGNORE INTO observations VALUES (?,?,?)', (key, digest, raw))
    return 'duplicate' if old else 'appended'


class DecisionWriter:
    def __init__(self, directory, capacity=1024):
        self.path = Path(directory)/'decisions.sqlite'
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.queue = queue.Queue(maxsize=capacity)
        self.dropped = self.errors = self.written = 0
        self.queued = 0
        self.last_error = ''
        self.last_success_ts_s = None
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self.thread = threading.Thread(target=self._run, name='entry_opt_audit', daemon=True)
        self.thread.start()

    def publish(self, row):
        try:
            # Freeze before handoff, never share the mutable engine or book.
            import json
            frozen = json.loads(canonical(row))
        except (ValueError, TypeError):
            with self._lock:
                self.dropped += 1
            return 'drop'
        with self._lock:
            if self._stop.is_set():
                self.dropped += 1
                return 'drop'
            try:
                self.queue.put_nowait(frozen)
                self.queued += 1
                return 'queued'
            except queue.Full:
                self.dropped += 1
                return 'drop'

    def health(self):
        with self._lock:
            return dict(queued=self.queued, written=self.written, errors=self.errors,
                        dropped=self.dropped, last_error=self.last_error,
                        last_success_ts_s=self.last_success_ts_s,
                        queue_depth=self.queue.qsize(), queue_capacity=self.queue.maxsize,
                        running=self.thread.is_alive(), closed=self._stop.is_set(),
                        drain_incomplete=self._stop.is_set() and self.thread.is_alive())

    def _run(self):
        while not self._stop.is_set() or not self.queue.empty():
            try:
                row = self.queue.get(timeout=0.1)
            except queue.Empty:
                continue
            try:
                append_observation(self.path, row)
                with self._lock:
                    self.written += 1
                    self.last_success_ts_s = time.time()
            except Exception as exc:
                with self._lock:
                    self.errors += 1
                    self.last_error = type(exc).__name__
            finally:
                self.queue.task_done()

    def close(self):
        with self._lock:
            self._stop.set()
        self.thread.join(timeout=2)
