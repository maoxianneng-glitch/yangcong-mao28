import queue
from pathlib import Path

from dotenv import load_dotenv

_ENV_PATH = Path(__file__).resolve().parent.parent / ".env"


def _read_target_max() -> int:
    load_dotenv(_ENV_PATH, override=True)
    import os
    raw = (os.getenv("RESEARCH_WRITE_QUEUE_MAX") or "20000").strip()
    return max(100, min(200_000, int(raw)))


def _apply_to_store(store) -> str | None:
    if store is None:
        return None
    target = _read_target_max()
    if hasattr(store, "resize_write_queue"):
        if store.resize_write_queue(target):
            return f"RESEARCH_WRITE_QUEUE_MAX → {target}"
        return None
    current = getattr(getattr(store, "_write_queue", None), "maxsize", None)
    if current == target:
        return None
    old_queue = store._write_queue
    new_queue = queue.Queue(maxsize=target)
    while not old_queue.empty():
        try:
            new_queue.put_nowait(old_queue.get_nowait())
        except Exception:
            break
    store._write_queue = new_queue
    if hasattr(store, "_write_queue_max"):
        store._write_queue_max = target
    return f"RESEARCH_WRITE_QUEUE_MAX → {target}"


def on_hot_reload(cfg, state) -> list[str]:
    store = getattr(state, "research_store", None)
    msg = _apply_to_store(store)
    return [msg] if msg else []
