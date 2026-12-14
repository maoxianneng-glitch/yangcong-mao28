"""
异步日志系统 — 使用 QueueHandler 避免磁盘 I/O 阻塞事件循环
自定义 TRADE 级别，交易事件单独格式化
"""
from __future__ import annotations
import atexit
import copy
import os
import threading
import logging
import logging.handlers
import queue
import re
import sys
from typing import Optional

_listener: Optional[logging.handlers.QueueListener] = None

_SENSITIVE_PATTERNS = (
    (re.compile(r"(?i)(api\.telegram\.org/bot)[^/\s\"\']+"), r"\1REDACTED"),
    (re.compile(r"(?i)(signature=)[^&\s]+"), r"\1REDACTED"),
    (re.compile(r"(?i)(listenKey=)[^&\s]+"), r"\1REDACTED"),
    (re.compile(r"(?i)(X-MBX-APIKEY\s*[:=]\s*)[^\s,]+"), r"\1REDACTED"),
    (re.compile(r"(?i)(apiKey\s*[:=]\s*)[^\s,&]+"), r"\1REDACTED"),
    (re.compile(r"(?i)(secret\s*[:=]\s*)[^\s,&]+"), r"\1REDACTED"),
    (
        re.compile(r"(?i)(wss://fstream\.binance\.com/ws/)[^\s,]+"),
        r"\1REDACTED",
    ),
)


def redact_sensitive(text: str) -> str:
    redacted = str(text)
    for pattern, replacement in _SENSITIVE_PATTERNS:
        redacted = pattern.sub(replacement, redacted)
    return redacted


class _RedactingFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        return redact_sensitive(super().format(record))

# ── 自定义 TRADE 日志级别（介于 INFO 和 WARNING 之间）────────────────
TRADE_LEVEL = 25
logging.addLevelName(TRADE_LEVEL, "TRADE")


def trade(self, message, *args, **kwargs):
    if self.isEnabledFor(TRADE_LEVEL):
        self._log(TRADE_LEVEL, message, args, **kwargs)


logging.Logger.trade = trade  # type: ignore


class _AsyncQueueHandler(logging.handlers.QueueHandler):
    """Producer never formats a message or falls back to stderr on failure."""
    def prepare(self, record):
        return copy.copy(record)

    def handleError(self, record):
        _health["dropped"] += 1

    def enqueue(self, record):
        self.queue.put_nowait(record)
        _health["enqueued"] += 1


class _FileHandler(logging.handlers.RotatingFileHandler):
    def handleError(self, record):
        _record_write_error(sys.exc_info()[1])


def _record_write_error(exc):
    _health["write_errors"] += 1
    _health["last_error"] = redact_sensitive(str(exc))[:500]


class _FileListener(logging.handlers.QueueListener):
    """Bounded shutdown, including a full queue; sink failures cannot kill the thread."""
    def __init__(self, log_queue, handler):
        super().__init__(log_queue, handler, respect_handler_level=True)
        self._stopping = threading.Event()

    def _monitor(self):
        while True:
            try:
                record = self.queue.get(timeout=0.1)
            except queue.Empty:
                if self._stopping.is_set():
                    return
                continue
            try:
                before = _health["write_errors"]
                self.handle(record)
                if before == _health["write_errors"]:
                    _health["written"] += 1
            except Exception as exc:
                _record_write_error(exc)
            finally:
                self.queue.task_done()

    def stop(self, timeout=2.0):
        self._stopping.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout)
            if thread.is_alive():
                return False
        self._thread = None
        for handler in self.handlers:
            handler.close()
        return True


_health = {"enqueued": 0, "written": 0, "dropped": 0, "write_errors": 0, "last_error": ""}
_queue_handler = None
_log_path = None


def logging_health() -> dict:
    listener = _listener
    thread = getattr(listener, "_thread", None)
    return {
        **_health,
        "queue_depth": listener.queue.qsize() if listener else 0,
        "listener_alive": bool(thread and thread.is_alive()),
    }


def shutdown_logging() -> bool:
    """Best-effort drain on process exit; never wait forever for a failed disk."""
    global _listener
    if _listener is not None:
        if not _listener.stop():
            return False
        _listener = None
    return True


atexit.register(shutdown_logging)


def setup_logger(log_file: str = "yangcong.log", level: str = "INFO", *,
                 queue_capacity: int = 10000) -> logging.Logger:
    """Own the process root logger; file I/O and formatting run only in the listener.

    Real-money processes have no Rich Live UI. No console sink is installed, even
    for third-party warnings or logging failures, so output cannot re-enter Rich.
    """
    global _listener, _queue_handler, _log_path
    lvl = getattr(logging, level.upper(), logging.INFO)
    if not isinstance(lvl, int):
        lvl = logging.INFO
    path = os.path.abspath(log_file)
    if _listener is not None and _log_path == path:
        logging.getLogger().setLevel(lvl)
        _queue_handler.setLevel(lvl)
        return logging.getLogger("yangcong")
    if _listener is not None and not shutdown_logging():
        raise RuntimeError("previous logging listener did not stop")
    log_queue = queue.Queue(maxsize=max(1, int(queue_capacity)))
    file_handler = _FileHandler(
        log_file, maxBytes=50 * 1024 * 1024, backupCount=5, encoding="utf-8",
    )
    file_handler.setFormatter(_RedactingFormatter(
        "%(asctime)s | %(levelname)-7s | %(module)-15s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    ))
    handler = _AsyncQueueHandler(log_queue)
    handler.setLevel(lvl)
    root = logging.getLogger()
    # setup_logger owns logging for this standalone process, not a library host.
    root.handlers[:] = [handler]
    root.setLevel(lvl)
    # Request URLs may contain credentials; keep third-party request chatter off.
    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.WARNING)
    app = logging.getLogger("yangcong")
    app.handlers.clear()
    app.setLevel(logging.NOTSET)
    app.propagate = True
    # A third-party logger with propagate=False and no handlers must not hit stderr.
    logging.lastResort = handler
    for key in _health:
        _health[key] = "" if key == "last_error" else 0
    _queue_handler = handler
    _log_path = path
    _listener = _FileListener(log_queue, file_handler)
    _listener.start()
    return app


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(f"yangcong.{name}")
