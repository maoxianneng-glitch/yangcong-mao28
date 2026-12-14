"""Telegram / 网页手动名单的额外白名单（不写 .env，不进 trading_cfg 哈希）。

.env 的 MANUAL_HOLD_SYMBOLS 仍是常驻名单（BTC/SPCX）。
网页加入或手动做多成功后把该币追加到 data/manual_hold_extra.json，
Config.manual_hold_set = env ∪ extra，重启后仍不让 R45 接管。
"""
from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from pathlib import Path
from typing import Optional

log = logging.getLogger("manual-hold-registry")

_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_PATH = _ROOT / "data" / "manual_hold_extra.json"
_lock = threading.Lock()
_cache_key: tuple[str, float] | None = None
_cache_symbols: frozenset[str] = frozenset()
# 刚点 + 还没开仓：留一会儿，避免下一拍快照就把名额清掉。
# 已经开过仓再平掉：立刻移出，不等这段时间。
EXTRA_IDLE_GRACE_S = 600.0


def whitelist_source(symbol: str, env_symbols: set[str], extra_symbols: set[str]) -> str:
    """标记手动持仓观测行的名单来源。"""
    if symbol in env_symbols:
        return "both" if symbol in extra_symbols else "env"
    return "extra" if symbol in extra_symbols else "snapshot"


def extra_path() -> Path:
    raw = (os.getenv("MANUAL_HOLD_EXTRA_PATH") or "").strip()
    return Path(raw) if raw else _DEFAULT_PATH


def normalize_manual_symbol(symbol: str) -> str:
    s = (symbol or "").strip().upper().replace(" ", "")
    if not s:
        return ""
    s = s.replace("-", "")
    if s.endswith("/USDT:USDT"):
        return s
    if s.endswith("/USDT"):
        return f"{s}:USDT"
    if "/" not in s and s.endswith("USDT") and s != "USDT":
        base = s[:-4]
        if base:
            return f"{base}/USDT:USDT"
    if "/" not in s:
        return f"{s}/USDT:USDT"
    return s


def is_plausible_manual_symbol(symbol: str) -> bool:
    canon = normalize_manual_symbol(symbol)
    if not canon.endswith("/USDT:USDT"):
        return False
    base = canon[: -len("/USDT:USDT")]
    return bool(re.fullmatch(r"[A-Z0-9]{2,32}", base)) and base != "USDT"


def parse_manual_hold_symbols(raw: str | None) -> set[str]:
    out: set[str] = set()
    for item in (raw or "").replace("，", ",").split(","):
        s = normalize_manual_symbol(item)
        if s:
            out.add(s)
    return out


def _read_payload(path: Path) -> tuple[set[str], dict[str, float], set[str]]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return set(), {}, set()
    except (OSError, json.JSONDecodeError, TypeError, ValueError) as e:
        log.warning("手动白名单 extra 读失败 %s: %s", path, e)
        return set(), {}, set()
    raw_list = payload.get("symbols") if isinstance(payload, dict) else payload
    if not isinstance(raw_list, list):
        return set(), {}, set()
    symbols: set[str] = set()
    for item in raw_list:
        if isinstance(item, str):
            s = normalize_manual_symbol(item)
            if s:
                symbols.add(s)
    added_at: dict[str, float] = {}
    raw_added = payload.get("added_at") if isinstance(payload, dict) else None
    if isinstance(raw_added, dict):
        for key, val in raw_added.items():
            canon = normalize_manual_symbol(str(key))
            if canon not in symbols:
                continue
            try:
                added_at[canon] = float(val)
            except (TypeError, ValueError):
                continue
    held_once: set[str] = set()
    raw_held = payload.get("held_once") if isinstance(payload, dict) else None
    if isinstance(raw_held, list):
        for item in raw_held:
            if isinstance(item, str):
                canon = normalize_manual_symbol(item)
                if canon in symbols:
                    held_once.add(canon)
    return symbols, added_at, held_once


def _read_file(path: Path) -> set[str]:
    symbols, _, _ = _read_payload(path)
    return symbols


def _write_payload(
    path: Path,
    symbols: set[str],
    added_at: dict[str, float],
    held_once: set[str],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    clean_added = {
        k: float(v) for k, v in added_at.items() if k in symbols
    }
    payload = {
        "symbols": sorted(symbols),
        "added_at": {k: clean_added[k] for k in sorted(clean_added)},
        "held_once": sorted(s for s in held_once if s in symbols),
    }
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    os.replace(tmp, path)
    global _cache_key, _cache_symbols
    _cache_key = None
    _cache_symbols = frozenset()


def load_extra_symbols(path: Optional[Path] = None) -> set[str]:
    p = path or extra_path()
    try:
        mtime = p.stat().st_mtime
    except FileNotFoundError:
        return set()
    except OSError:
        return set()
    key = (str(p), mtime)
    global _cache_key, _cache_symbols
    with _lock:
        if _cache_key == key:
            return set(_cache_symbols)
        symbols = frozenset(_read_file(p))
        _cache_key = key
        _cache_symbols = symbols
        return set(symbols)


_DEAD_EXTERNAL_STATUSES = frozenset({"CANCELED", "REJECTED", "EXPIRED", "IGNORED"})


def should_remember_external_open(
    *,
    side: str = "",
    reduce_only: bool = False,
    client_order_id: str = "",
    status: str = "",
) -> bool:
    """币安 App/网页做多（非策略、非减仓）才自动进 extra。"""
    if reduce_only:
        return False
    if str(side or "").strip().lower() != "buy":
        return False
    if str(status or "").strip().upper() in _DEAD_EXTERNAL_STATUSES:
        return False
    cid = str(client_order_id or "").strip().lower()
    if cid.startswith("yc4_"):
        return False
    return True


def remember_external_open(symbol: str, path: Optional[Path] = None) -> bool:
    """外部做多写入 extra。已在名单则 False。"""
    return add_manual_hold_symbol(symbol, path=path)


def add_manual_hold_symbol(symbol: str, path: Optional[Path] = None) -> bool:
    """写入 extra 文件。已在名单则 False；新加入 True。空 symbol 抛 ValueError。"""
    canon = normalize_manual_symbol(symbol)
    if not canon:
        raise ValueError("手动白名单 symbol 为空")
    p = path or extra_path()
    with _lock:
        current, added_at, held_once = _read_payload(p)
        if canon in current:
            return False
        current.add(canon)
        added_at[canon] = time.time()
        _write_payload(p, current, added_at, held_once)
        log.info("手动白名单 extra 加入 %s", canon)
        return True


def remove_manual_hold_symbol(symbol: str, path: Optional[Path] = None) -> bool:
    """从 extra 去掉一币。.env 常驻名单不受影响。不在 extra 则 False。"""
    canon = normalize_manual_symbol(symbol)
    if not canon:
        raise ValueError("手动白名单 symbol 为空")
    p = path or extra_path()
    with _lock:
        current, added_at, held_once = _read_payload(p)
        if canon not in current:
            return False
        current.discard(canon)
        added_at.pop(canon, None)
        held_once.discard(canon)
        _write_payload(p, current, added_at, held_once)
        log.info("手动白名单 extra 移出 %s", canon)
        return True


def sync_extra_after_snapshot(
    *,
    held_symbols: set[str],
    keep_symbols: set[str],
    env_symbols: set[str],
    now: Optional[float] = None,
    grace_s: float = EXTRA_IDLE_GRACE_S,
    path: Optional[Path] = None,
) -> list[str]:
    """有仓/有挂单的 extra 留下；开过再空仓立刻摘掉；刚加入空闲的给 grace。

    .env 常驻币即使也在 extra 里也不动。返回被移出的 symbol。
    """
    p = path or extra_path()
    ts = float(now if now is not None else time.time())
    grace = max(0.0, float(grace_s))
    held = {normalize_manual_symbol(s) for s in held_symbols}
    held.discard("")
    keep = {normalize_manual_symbol(s) for s in keep_symbols}
    keep.discard("")
    env = {normalize_manual_symbol(s) for s in env_symbols}
    env.discard("")
    with _lock:
        current, added_at, held_once = _read_payload(p)
        if not current:
            return []
        held_once |= {s for s in held if s in current}
        stay: set[str] = set()
        removed: list[str] = []
        for sym in current:
            if sym in env:
                stay.add(sym)
                continue
            if sym in keep:
                stay.add(sym)
                continue
            if sym in held_once:
                removed.append(sym)
                continue
            added = float(added_at.get(sym) or 0.0)
            if added > 0 and (ts - added) < grace:
                stay.add(sym)
                continue
            removed.append(sym)
        if not removed:
            if held & current:
                _write_payload(p, current, added_at, held_once)
            return []
        stay_held = {s for s in held_once if s in stay}
        stay_added = {k: v for k, v in added_at.items() if k in stay}
        _write_payload(p, stay, stay_added, stay_held)
        removed.sort()
        log.info("手动白名单 extra 自动移出 %s", ",".join(removed))
        return removed


def reset_extra_cache_for_tests() -> None:
    global _cache_key, _cache_symbols
    with _lock:
        _cache_key = None
        _cache_symbols = frozenset()
