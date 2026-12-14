"""手动仓盈亏账本：加仓和减掉一部分各记一行。加仓不改累计盈亏。"""
from __future__ import annotations

import json
import logging
import os
import time
from pathlib import Path
from typing import Optional

log = logging.getLogger("manual-hold-pnl")

_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_PATH = _ROOT / "data" / "manual_hold_pnl.jsonl"


def pnl_path() -> Path:
    raw = (os.getenv("MANUAL_HOLD_PNL_PATH") or "").strip()
    return Path(raw) if raw else _DEFAULT_PATH


def append_manual_event(
    *,
    kind: str,
    symbol: str,
    price: float = 0,
    pnl_usdt: float = 0,
    amount: float = 0,
    adds: int = 0,
    ts: Optional[float] = None,
) -> dict:
    """加仓或平仓记一行。加仓不改累计盈亏。"""
    event = "add" if str(kind or "") == "add" else "close"
    row = {
        "ts": float(ts if ts is not None else time.time()),
        "kind": event,
        "symbol": str(symbol or ""),
        "name": str(symbol or "").replace("/USDT:USDT", ""),
        "entry": float(price or 0),
        "exit": float(price or 0) if event == "close" else 0.0,
        "price": float(price or 0),
        "amount": float(amount or 0),
        "pnl_usdt": 0.0 if event == "add" else float(pnl_usdt or 0),
        "adds": int(adds or 0),
    }
    p = pnl_path()
    p.parent.mkdir(parents=True, exist_ok=True)
    with p.open("a", encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")
    return row


def append_manual_close(
    *,
    symbol: str,
    entry: float,
    exit_px: float,
    pnl_usdt: float,
    adds: int = 0,
    ts: Optional[float] = None,
) -> dict:
    """整笔平完记一行。旧调用仍走这里。"""
    return append_manual_event(
        kind="close",
        symbol=symbol,
        price=float(exit_px or entry or 0),
        pnl_usdt=pnl_usdt,
        adds=adds,
        ts=ts,
    )


def load_manual_closes(*, limit: int = 80) -> list[dict]:
    p = pnl_path()
    try:
        lines = p.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return []
    except OSError as e:
        log.warning("读手动仓盈亏账本失败 %s: %s", p, e)
        return []
    rows: list[dict] = []
    for line in lines:
        raw = line.strip()
        if not raw:
            continue
        try:
            row = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if isinstance(row, dict) and row.get("symbol"):
            rows.append(row)
    take = max(1, int(limit))
    return rows[-take:]


def manual_pnl_curve(closes: list[dict]) -> dict:
    """按时间累计已实现盈亏。"""
    points: list[dict] = []
    cum = 0.0
    for row in closes:
        kind = "add" if str(row.get("kind") or "") == "add" else "close"
        pnl = 0.0 if kind == "add" else float(row.get("pnl_usdt") or 0)
        cum += pnl
        price = row.get("price")
        if price in (None, ""):
            price = row.get("exit") if kind == "close" else row.get("entry")
        points.append({
            "ts": float(row.get("ts") or 0),
            "kind": kind,
            "symbol": row.get("symbol") or "",
            "name": row.get("name") or str(row.get("symbol") or "").replace("/USDT:USDT", ""),
            "price": float(price or 0),
            "amount": float(row.get("amount") or 0),
            "pnl_usdt": pnl,
            "cum": round(cum, 4),
            "adds": int(row.get("adds") or 0),
        })
    return {
        "points": points,
        "count": len(points),
        "realized_usdt": round(cum, 4),
    }
