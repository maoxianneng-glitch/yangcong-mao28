"""观测台相册专用只读连接，不初始化 schema、不共享交易连接和锁。"""
from __future__ import annotations
import json
import sqlite3
import threading
import time
from pathlib import Path
from core.shadow import ResearchStore


def _checked_read(method):
    def checked(self, *args, **kwargs):
        try:
            return method(self, *args, **kwargs)
        except Exception as exc:
            self._read_error = f"{method.__name__}: {exc}"
            raise
    return checked


class ResearchAlbumReader:
    # 仅复用只读方法，不继承写入、迁移及 writer 生命周期。
    query_paper_micro_events = _checked_read(ResearchStore.query_paper_micro_events)
    paper_micro_cutover_ts_s = _checked_read(ResearchStore.paper_micro_cutover_ts_s)
    paper_micro_album_epoch_ts_s = _checked_read(ResearchStore.paper_micro_album_epoch_ts_s)
    paper_micro_album_version = _checked_read(ResearchStore.paper_micro_album_version)
    paper_micro_kind_counts = _checked_read(ResearchStore.paper_micro_kind_counts)
    paper_micro_bar_quality = _checked_read(ResearchStore.paper_micro_bar_quality)
    summarize_paper_micro_exits = _checked_read(ResearchStore.summarize_paper_micro_exits)

    _decode_paper_micro_row = staticmethod(ResearchStore._decode_paper_micro_row)

    def __init__(self, db_path: str, writer_health: dict, *, timeout_s: float = 10.0):
        self._read_error = ""
        self._lock = threading.Lock()
        self._writer_health = dict(writer_health)
        self._deadline = time.monotonic() + timeout_s
        self._conn = sqlite3.connect(Path(db_path).resolve().as_uri() + "?mode=ro", uri=True, timeout=1.0)
        self._conn.execute("PRAGMA query_only=ON")
        self._conn.set_progress_handler(lambda: int(time.monotonic() >= self._deadline), 1000)
        self._conn.execute("BEGIN")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self._conn.close()
        if exc_type is None and time.monotonic() >= self._deadline:
            raise TimeoutError("live micro album read exceeded deadline")
        if exc_type is None and self._read_error:
            raise RuntimeError(self._read_error)

    def health(self):
        return dict(self._writer_health)

    @_checked_read
    def paper_micro_contract_metadata(self):
        with self._lock:
            rows = self._conn.execute(
                "SELECT key,value_json FROM paper_micro_meta WHERE key IN "
                "('collection_contract_version','previous_contract_version','last_contract_reset_ts_s','cutover_ts_s')"
            ).fetchall()
        result = {"schema": "paper_micro_event_v4"}
        for key, raw in rows:
            result[key] = json.loads(raw)
        return result
