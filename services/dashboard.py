"""
洋葱只读观测台后端（zero-dependency）。

设计原则：
  - 只读：data/cockpit.json、data/manual_hold.json、shadow.db（含纸仓微观 v4）、positions.json、trades.jsonl
  - 零依赖：仅用 Python 标准库
  - 主进程写快照，本服务只读；绝不连交易所、不下单

启动：  python3 -m services.dashboard  [--port 8787] [--host 127.0.0.1]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import random
import sqlite3
import threading
import time
import urllib.request
import zlib
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

from core.naming import normalize_strategy_id, strategy_display_name
from core.wall_ledger import FEATURE_VERSION as WALL_FEATURE_VERSION
from services.trader_research import Store as TraderResearchStore, run as run_trader_research

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_DATA_DIR = os.path.join(_ROOT, "data")
_DB_PATH = os.path.join(_DATA_DIR, "shadow.db")
_TOKEN_FILE = os.path.join(_DATA_DIR, "dashboard_token")
_LOCAL_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def _dashboard_token() -> str:
    """可变操作口令。优先环境变量；否则读写 data/dashboard_token（启动时生成）。"""
    env = (os.getenv("DASHBOARD_API_TOKEN") or "").strip()
    if env:
        return env
    try:
        if os.path.isfile(_TOKEN_FILE):
            got = open(_TOKEN_FILE, encoding="utf-8").read().strip()
            if got:
                return got
    except OSError:
        pass
    token = hashlib.sha256(f"yc-dash-{time.time()}-{os.getpid()}-{random.random()}".encode()).hexdigest()[:32]
    try:
        os.makedirs(_DATA_DIR, exist_ok=True)
        tmp = _TOKEN_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(token + "\n")
        os.replace(tmp, _TOKEN_FILE)
        os.chmod(_TOKEN_FILE, 0o600)
    except OSError:
        pass
    return token


def _request_token(headers) -> str:
    auth = (headers.get("Authorization") or "").strip()
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return (headers.get("X-Dashboard-Token") or "").strip()


def _host_is_local(headers) -> bool:
    host = (headers.get("Host") or "").split(":")[0].strip().lower()
    return host in _LOCAL_HOSTS


def _origin_ok(headers) -> bool:
    """同机页面请求允许；无 Origin 的本地工具也允许（仍要带 token）。"""
    origin = (headers.get("Origin") or "").strip()
    if not origin:
        return True
    try:
        from urllib.parse import urlparse as _up
        host = (_up(origin).hostname or "").lower()
        return host in _LOCAL_HOSTS
    except Exception:
        return False


def _authorize_mutator(headers) -> tuple[bool, str]:
    if not _host_is_local(headers):
        return False, "仅允许本机 Host 访问可变接口"
    if not _origin_ok(headers):
        return False, "Origin 非本机，拒绝"
    expect = _dashboard_token()
    if not expect:
        return False, "服务端未配置 DASHBOARD_API_TOKEN"
    got = _request_token(headers)
    if not got or got != expect:
        return False, "缺少或错误的 Dashboard Token（Authorization: Bearer …）"
    return True, ""


_POS_FILE = os.path.join(_DATA_DIR, "positions.json")
_TRADES_FILE = os.path.join(_DATA_DIR, "trades.jsonl")
_COCKPIT_FILE = os.path.join(_DATA_DIR, "cockpit.json")
_WEB_DIST = os.path.join(_ROOT, "web", "dist")

_WIN_1H = 0.01


def _runtime_versions_payload() -> dict:
    """当前交易口径版本：优先主进程 cockpit 快照，避免 dashboard 进程指纹漂移。"""
    try:
        cockpit, _err = _read_json(_COCKPIT_FILE)
        snap = (cockpit or {}).get("snapshot") or cockpit or {}
        runtime = snap.get("runtime_versions") if isinstance(snap, dict) else None
        ts = float((cockpit or {}).get("ts") or snap.get("ts") or 0)
        age = time.time() - ts if ts > 0 else 1e9
        if (
            isinstance(runtime, dict)
            and runtime.get("ok")
            and runtime.get("code_version")
            and age <= 120
        ):
            out = dict(runtime)
            out["source"] = runtime.get("source") or "cockpit"
            out["cockpit_age_sec"] = round(age, 1)
            out["authoritative"] = True
            return out
    except Exception:
        pass
    try:
        from core.config import Config
        from core.research import current_code_version
        from core.trading_caliber import runtime_versions

        return {
            "ok": True,
            "error": None,
            "source": "dashboard_local",
            "authoritative": False,
            **runtime_versions(Config(), code_version=current_code_version()),
        }
    except Exception as exc:  # noqa: BLE001 — 只读 API 必须 fail-open
        return {
            "ok": False,
            "error": str(exc),
            "schema": "trading_cfg_v1",
            "code_version": "",
            "by_strategy": {},
            "source": "dashboard_local",
            "authoritative": False,
        }
_STALE_SEC = 60  # 快照超过此秒数视为过期。2 核实盘拼 3MB 快照会偶发超过 20s，20 会把顶栏误打成「服务器异常」
_MICRO_ANALYSIS_ROW_LIMIT = 20_000
_MICRO_COVERAGE_ROW_LIMIT = 10_000
_MICRO_FEATURES = (
    "price_change_1s_ratio",
    "price_change_5s_ratio",
    "price_change_60s_ratio",
    "price_change_300s_ratio",
    "aggressive_buy_1s_ratio",
    "aggressive_buy_5s_ratio",
    "aggressive_buy_60s_ratio",
    "aggressive_buy_300s_ratio",
    "aggressive_flow_imbalance_1s_ratio",
    "aggressive_flow_imbalance_5s_ratio",
    "aggressive_flow_imbalance_60s_ratio",
    "aggressive_flow_imbalance_300s_ratio",
    "sell_pressure_fading_60s_vs_300s_ratio",
    "trade_count_60s",
    "trade_count_300s",
    "buy_trade_count_5s",
    "buy_trade_count_60s",
    "sell_trade_count_5s",
    "sell_trade_count_60s",
    "sell_max_notional_5s_usdt",
    "sell_max_notional_60s_usdt",
    "sell_top5_share_5s",
    "sell_top5_share_60s",
    "reclaim_3s_ratio",
    "event_coverage_60s_ms",
    "event_coverage_300s_ms",
)


def _micro_analysis_stage(frame_reason: str) -> str:
    """阶段冻结帧与同名事件帧属于同一候选×阶段。"""
    reason = str(frame_reason or "")
    prefix = "strategy_lab_stage:"
    return reason[len(prefix):] if reason.startswith(prefix) else reason


def _db():
    if not os.path.exists(_DB_PATH):
        return None
    conn = sqlite3.connect(f"file:{_DB_PATH}?mode=ro", uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


def _table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {
        str(row[1])
        for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
    }


def _candidate_columns(conn: sqlite3.Connection) -> set[str]:
    return _table_columns(conn, "candidates")


def _row_get(row: sqlite3.Row, key: str, default=None):
    return row[key] if key in row.keys() else default


def _row_to_dict(row: sqlite3.Row) -> dict:
    d = dict(row)
    for k in (
        "regime_flags", "v4_components", "base_v4_components",
        "v5_components", "metrics_json", "portfolio_risk_json",
        "data_eligibility_json",
        "label_quality_json", "shadow_exit_variants_json",
    ):
        v = d.get(k)
        if isinstance(v, str) and v:
            try:
                d[k] = json.loads(v)
            except Exception:
                pass
    mappings = {
        "created_ts_s": "created_ts",
        "strategy_id": "strategy",
        "setup_type": "entry_type",
        "final_v5_score": "v4_total",
        "drawdown_24h_ratio": "drop_24h",
        "volume_rate_multiple": "vol_spike",
        "aggressive_buy_ratio": "buy_ratio",
        "left_leg_drawdown_ratio": "crash_depth",
        "signal_price": "signal_px",
        "size_multiplier": "position_mult",
        "forward_return_1m_ratio": "ret_1m",
        "forward_return_5m_ratio": "ret_5m",
        "forward_return_15m_ratio": "ret_15m",
        "forward_return_30m_ratio": "ret_30m",
        "forward_return_1h_ratio": "ret_1h",
        "max_favorable_excursion_ratio": "mfe",
        "max_adverse_excursion_ratio": "mae",
        "time_to_mfe_s": "t_mfe",
        "time_to_mae_s": "t_mae",
        "price_source": "px_source",
        "last_price": "last_px",
        "last_stamp_ts_s": "last_stamp_ts",
        "realized_pnl_usdt": "realized_pnl",
    }
    for canonical, legacy in mappings.items():
        if d.get(canonical) is None:
            d[canonical] = d.get(legacy)
        if legacy not in d or d.get(legacy) is None:
            d[legacy] = d.get(canonical)
    d["strategy_id"] = normalize_strategy_id(d.get("strategy_id") or d.get("strategy"))
    d["strategy_display_name"] = strategy_display_name(d["strategy_id"])
    return d


def _avg(vals):
    vals = [v for v in vals if v is not None]
    return round(sum(vals) / len(vals), 5) if vals else None


def _mean_ci95(vals) -> tuple[float | None, float | None, float | None]:
    """均值与近似 95% CI；小样本只展示均值，不伪造稳定区间。"""
    numbers = [float(v) for v in vals if v is not None]
    mean = _avg(numbers)
    if len(numbers) < 2:
        return mean, None, None
    raw_mean = sum(numbers) / len(numbers)
    variance = sum((value - raw_mean) ** 2 for value in numbers) / (len(numbers) - 1)
    margin = 1.96 * math.sqrt(variance / len(numbers))
    return mean, round(raw_mean - margin, 5), round(raw_mean + margin, 5)


def _wilson_ci95(successes: int, total: int) -> tuple[float | None, float | None]:
    if total <= 0:
        return None, None
    z = 1.96
    p = successes / total
    denominator = 1 + z * z / total
    centre = (p + z * z / (2 * total)) / denominator
    margin = z * math.sqrt((p * (1 - p) + z * z / (4 * total)) / total) / denominator
    return round(max(0.0, centre - margin), 4), round(min(1.0, centre + margin), 4)


def _pearson(pairs: list[tuple[float, float]], minimum_count: int = 20) -> float | None:
    """探索性相关系数；样本不足或任一侧无方差时不返回数字。"""
    if len(pairs) < minimum_count:
        return None
    xs = [float(pair[0]) for pair in pairs]
    ys = [float(pair[1]) for pair in pairs]
    mean_x, mean_y = sum(xs) / len(xs), sum(ys) / len(ys)
    covariance = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys))
    variance_x = sum((x - mean_x) ** 2 for x in xs)
    variance_y = sum((y - mean_y) ** 2 for y in ys)
    if variance_x <= 0 or variance_y <= 0:
        return None
    return round(covariance / math.sqrt(variance_x * variance_y), 4)


def _append_version_filter(where: list[str], args: list, column: str,
                           value: str, prefix: str = "") -> None:
    if value in ("legacy", "__legacy__"):
        where.append(f"({prefix}{column} IS NULL OR {prefix}{column}='')")
    else:
        where.append(f"{prefix}{column}=?")
        args.append(value)


def _append_config_schema_filter(
    where: list[str],
    args: list,
    value: str,
    *,
    prefix: str = "",
    schema_column_present: bool,
) -> None:
    """按逻辑 schema 过滤；迁移前有 hash/空 schema 的行属于旧全量口径。"""
    if value in ("legacy_full_cfg", "legacy", "__legacy__"):
        if schema_column_present:
            where.append(
                f"({prefix}config_hash_schema='legacy_full_cfg' OR "
                f"(COALESCE({prefix}config_hash_schema,'')='' AND "
                f"COALESCE({prefix}config_hash,'')!=''))"
            )
        else:
            where.append(f"COALESCE({prefix}config_hash,'')!=''")
    elif value in ("unversioned", "__unversioned__"):
        where.append(f"COALESCE({prefix}config_hash,'')=''")
    elif schema_column_present:
        where.append(f"{prefix}config_hash_schema=?")
        args.append(value)
    else:
        where.append("0")


def _candidate_scope(qs: dict, columns: set[str], alias: str = "") -> tuple[list[str], list]:
    """构造所有研究接口共用的策略/配置/代码版本/时间范围过滤。"""
    prefix = f"{alias}." if alias else ""
    strategy_col = "strategy_id" if "strategy_id" in columns else "strategy"
    created_col = "created_ts_s" if "created_ts_s" in columns else "created_ts"
    where: list[str] = []
    args: list = []
    if qs.get("strategy"):
        wanted = normalize_strategy_id(qs["strategy"][0])
        if wanted and wanted != "all":
            if strategy_col == "strategy" and wanted == "r45":
                where.append(f"lower({prefix}strategy) IN ('r45','yc4')")
            else:
                where.append(f"{prefix}{strategy_col}=?")
                args.append(wanted)
    if qs.get("config_hash"):
        _append_version_filter(where, args, "config_hash", qs["config_hash"][0], prefix)
    if qs.get("config_hash_schema"):
        schema_value = qs["config_hash_schema"][0]
        _append_config_schema_filter(
            where,
            args,
            schema_value,
            prefix=prefix,
            schema_column_present="config_hash_schema" in columns,
        )
    if qs.get("code_version") and "code_version" in columns:
        _append_version_filter(where, args, "code_version", qs["code_version"][0], prefix)
    for query_key, op in (("from_ts_s", ">="), ("to_ts_s", "<=")):
        if not qs.get(query_key):
            continue
        try:
            value = float(qs[query_key][0])
        except (TypeError, ValueError):
            continue
        where.append(f"{prefix}{created_col}{op}?")
        args.append(value)
    return where, args


def _canonical_trade(record: dict) -> dict:
    out = dict(record)
    out.setdefault("strategy_id", normalize_strategy_id(out.get("strategy") or "r45"))
    pairs = {
        "quantity_base": "amount",
        "execution_method": "entry_type",
        "margin_committed_usdt": "cost_usdt",
        "final_v5_score": "v4_score",
        "size_multiplier": "position_mult",
        "paper_trading": "dry_run",
        "event_ts_s": "ts",
    }
    for canonical, legacy in pairs.items():
        if out.get(canonical) is None:
            out[canonical] = out.get(legacy)
        if out.get(legacy) is None:
            out[legacy] = out.get(canonical)
    return out


def _read_json(path: str) -> tuple[dict | None, str | None]:
    if not os.path.exists(path):
        return None, f"文件不存在: {os.path.basename(path)}"
    try:
        with open(path) as f:
            return json.load(f), None
    except Exception as e:
        return None, str(e)


def _server_runtime_status(raw: dict | None, *, age_sec: float | None, stale: bool) -> dict:
    """主机 + 主进程运行摘要（dashboard 侧采集，不进交易路径）。"""
    import shutil

    load1 = load5 = load15 = None
    try:
        load1, load5, load15 = os.getloadavg()
    except OSError:
        pass
    cpu_count = os.cpu_count() or 1
    load1_pct = (
        round(100.0 * float(load1) / cpu_count) if load1 is not None else None
    )

    mem_total_gb = mem_avail_gb = None
    try:
        meminfo: dict[str, int] = {}
        with open("/proc/meminfo", "r", encoding="utf-8") as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 2 and parts[0].endswith(":"):
                    meminfo[parts[0][:-1]] = int(parts[1])
        # kB → GB
        if "MemTotal" in meminfo:
            mem_total_gb = round(meminfo["MemTotal"] / (1024 * 1024), 2)
        avail_kb = meminfo.get("MemAvailable", meminfo.get("MemFree"))
        if avail_kb is not None:
            mem_avail_gb = round(avail_kb / (1024 * 1024), 2)
    except Exception:
        pass

    disk_total_gb = disk_free_gb = disk_used_pct = None
    try:
        usage = shutil.disk_usage(_DATA_DIR if os.path.isdir(_DATA_DIR) else _ROOT)
        disk_total_gb = round(usage.total / (1024 ** 3), 1)
        disk_free_gb = round(usage.free / (1024 ** 3), 1)
        disk_used_pct = round(100.0 * (1.0 - usage.free / usage.total), 1) if usage.total else None
    except Exception:
        pass

    snap = raw or {}
    writer = snap.get("research_writer") or {}
    queues = snap.get("queues") or {}
    freshness = snap.get("data_freshness") or {}
    alerts = snap.get("alerts") or []

    writer_bad = bool(
        writer.get("emergency_write_paused")
        or int(writer.get("dropped") or 0) > 0
        or int(writer.get("write_failures") or 0) > 0
        or writer.get("shadow_db_soft_cap_hit")
    )
    queue_backlog = int(queues.get("r45_signals") or 0)
    ready = bool(snap.get("trading_ready", snap.get("startup_ready")))

    severity = "ok"
    if stale or not snap:
        severity = "bad"
    elif writer_bad or (disk_used_pct is not None and disk_used_pct >= 92):
        severity = "warn"
    elif not ready or queue_backlog > 0 or (disk_used_pct is not None and disk_used_pct >= 85):
        severity = "warn"

    label = {
        "ok": "服务器正常",
        "warn": "服务器告警",
        "bad": "服务器异常",
    }[severity]

    return {
        "severity": severity,
        "label": label,
        "host": {
            "load1": round(load1, 2) if load1 is not None else None,
            "load5": round(load5, 2) if load5 is not None else None,
            "load15": round(load15, 2) if load15 is not None else None,
            "cpu_count": cpu_count,
            "load1_pct": load1_pct,
            "mem_total_gb": mem_total_gb,
            "mem_avail_gb": mem_avail_gb,
            "disk_total_gb": disk_total_gb,
            "disk_free_gb": disk_free_gb,
            "disk_used_pct": disk_used_pct,
        },
        "main": {
            "pid": snap.get("pid"),
            "trading_ready": ready,
            "readiness_reason": snap.get("readiness_reason") or "",
            "heartbeat_age_sec": age_sec,
            "stale": stale,
            "radar_age_sec": freshness.get("radar_age_sec"),
            "engine_oldest_age_sec": freshness.get("engine_oldest_age_sec"),
            "alert_count": len(alerts) if isinstance(alerts, list) else 0,
        },
        "writer": {
            "queue_depth": writer.get("queue_depth"),
            "dropped": writer.get("dropped"),
            "write_failures": writer.get("write_failures"),
            "emergency_write_paused": bool(writer.get("emergency_write_paused")),
            "shadow_db_soft_cap_hit": bool(writer.get("shadow_db_soft_cap_hit")),
            "ok": not writer_bad,
        },
        "queues": {
            "r45_signals": queues.get("r45_signals"),
            "paper_shadow_queue": queues.get("paper_shadow_queue"),
            "background_tasks": queues.get("background_tasks"),
            "backlog": queue_backlog,
        },
    }


def _close_book_num(v, default=None):
    if v is None or v == "":
        return default
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


def _close_book_row(
    *,
    book: str,
    symbol: str,
    candidate_id: str = "",
    entry_price=None,
    exit_price=None,
    pnl_pct=None,
    pnl_usdt=None,
    reason: str = "",
    hold_seconds=None,
    closed_at=None,
    opened_at=None,
) -> dict:
    opened = _close_book_num(opened_at)
    closed = _close_book_num(closed_at)
    hold = _close_book_num(hold_seconds)
    if opened is None and closed is not None and hold is not None:
        opened = closed - hold
    return {
        "book": book,
        "candidate_id": str(candidate_id or ""),
        "symbol": str(symbol or ""),
        "entry_price": entry_price,
        "exit_price": exit_price,
        "pnl_pct": pnl_pct,
        "pnl_usdt": pnl_usdt,
        "reason": str(reason or ""),
        "hold_seconds": hold,
        "closed_at": closed,
        "opened_at": opened,
    }


def _read_trade_tail(limit: int) -> list[dict]:
    """共同读取最近的有效 JSON 行，按文件顺序从新到旧。"""
    rows = deque(maxlen=limit if limit > 0 else None)
    with open(_TRADES_FILE) as f:
        for line in f:
            if not (line := line.strip()):
                continue
            try:
                rows.append(json.loads(line))
            except (ValueError, RecursionError):
                continue
    # 兼容交易列表原有的切片语义：0 保留所有行，负值丢弃最旧的若干行。
    return list(rows)[-limit:][::-1]


def _close_book_live_rows(*, limit: int = 20) -> list[dict]:
    """实盘 OMS 已平仓（data/trades.jsonl）。不含 dry_run。"""
    if not os.path.exists(_TRADES_FILE):
        return []
    take = min(max(int(limit) * 20, 80), 2000)
    try:
        recent = [_canonical_trade(item) for item in _read_trade_tail(take)]
    except Exception:
        return []
    out: list[dict] = []
    for m in _merge_trades(recent):
        if m.get("open") or m.get("raw"):
            continue
        if m.get("dry_run"):
            continue
        closed_at = _close_book_num(m.get("closed_at"))
        if closed_at is None:
            continue
        out.append(_close_book_row(
            book="live",
            symbol=str(m.get("symbol") or ""),
            candidate_id=str(m.get("candidate_id") or ""),
            entry_price=_close_book_num(m.get("entry_price")),
            exit_price=_close_book_num(m.get("exit_price")),
            pnl_pct=_close_book_num(m.get("pnl_pct")),
            pnl_usdt=_close_book_num(m.get("pnl_usdt")),
            reason=str(m.get("reason") or ""),
            hold_seconds=_close_book_num(m.get("hold_seconds")),
            closed_at=closed_at,
            opened_at=_close_book_num(m.get("opened_at")),
        ))
        if len(out) >= max(1, int(limit)):
            break
    return out


def _recent_live_close_books(*, limit: int = 20) -> list[dict]:
    """读取和排序总览的实盘平仓记录。"""
    rows: list[dict] = []
    try:
        rows.extend(_close_book_live_rows(limit=limit))
    except Exception:
        pass
    rows.sort(key=lambda r: -float(r.get("closed_at") or 0))
    return rows


def _breadth_ladder_on_disk() -> dict:
    raw, err = _read_json(_POS_FILE)
    if err or not isinstance(raw, dict):
        return {}
    risk = raw.get("_r45_risk") if isinstance(raw.get("_r45_risk"), dict) else {}
    ladder = risk.get("breadth_ladder") if isinstance(risk.get("breadth_ladder"), dict) else {}
    return ladder


_BREADTH_SERIES_TTL_S = 30.0
_BREADTH_SERIES_CACHE: dict = {"ts": 0.0, "value": None}
_LIVE_MICRO_BODY_KEYS = (
    "positions", "recent_opens", "recent_closes", "recent_reject_outcomes",
)


def _read_latest_market_breadth() -> dict | None:
    if not os.path.isfile(_DB_PATH):
        return None
    try:
        conn = sqlite3.connect(f"file:{_DB_PATH}?mode=ro", uri=True, timeout=2)
        conn.row_factory = sqlite3.Row
        row = conn.execute(
            "SELECT created_ts_s, market_down_ratio, market_down_3pct_ratio, "
            "market_down_5pct_ratio, market_median_24h_pct, market_breadth_sample, "
            "market_breadth_age_s FROM market_context_series "
            "ORDER BY created_ts_s DESC LIMIT 1"
        ).fetchone()
        conn.close()
    except Exception:
        return None
    if row is None:
        return None
    from core.market_regime import breadth_from_context_row
    return breadth_from_context_row(dict(row))


def _latest_market_breadth() -> dict | None:
    """收绿占比。主进程快照里没有时才读库，并且半分钟内不重复打开。"""
    now = time.time()
    if now - float(_BREADTH_SERIES_CACHE["ts"]) < _BREADTH_SERIES_TTL_S:
        return _BREADTH_SERIES_CACHE["value"]
    value = _read_latest_market_breadth()
    _BREADTH_SERIES_CACHE["ts"] = now
    if value is not None:
        _BREADTH_SERIES_CACHE["value"] = value
    return _BREADTH_SERIES_CACHE["value"]


def _album_requested(qs: dict) -> bool:
    raw = qs.get("album") if isinstance(qs, dict) else None
    if isinstance(raw, list):
        raw = raw[0] if raw else ""
    return str(raw or "").strip().lower() in {"1", "true", "yes"}


def _live_micro_view(raw: dict, *, include_body: bool) -> dict:
    """心跳只留摘要；正文读取独立缓存，兼容旧内嵌正文，不重查研究库。"""
    existing = raw.get("live_micro")
    if not isinstance(existing, dict):
        return {}
    if include_body:
        if existing.get('storage') == 'separate_v1':
            from core.album_cache import request_album, read_album
            try:
                request_album(os.path.dirname(_COCKPIT_FILE))
                album = read_album(os.path.dirname(_COCKPIT_FILE))
            except OSError as exc:
                return {**existing, 'snapshot_error': type(exc).__name__}
            if album is not None:
                return {**album, 'snapshot_error': existing.get('snapshot_error') or ''}
            return {**existing, 'snapshot_error': 'album_requested_waiting_for_main'}
        return existing
    return {key: value for key, value in existing.items() if key not in _LIVE_MICRO_BODY_KEYS}


_BREADTH_ANCHOR_TTL_S = 30.0
_BREADTH_ANCHOR_CACHE: dict = {"ts": 0.0, "value": None}


def _read_breadth_anchor_times() -> dict[str, float]:
    """第一笔记锚的时刻。只读拒绝记录，半分钟内不重复打开研究库。"""
    if not os.path.isfile(_DB_PATH):
        return {}
    try:
        conn = sqlite3.connect(f"file:{_DB_PATH}?mode=ro", uri=True, timeout=2)
        rows = conn.execute(
            "SELECT symbol, MAX(event_ts_s) AS ts FROM funnel_events "
            "WHERE strategy IN ('r45','yc4') AND stage='breadth_ladder' "
            "AND decision='rejected' AND reason='breadth_first' GROUP BY symbol"
        ).fetchall()
        conn.close()
    except Exception:
        return {}
    out: dict[str, float] = {}
    for sym, ts in rows:
        try:
            noted = float(ts or 0)
        except (TypeError, ValueError):
            continue
        if sym and noted > 0:
            out[str(sym)] = noted
    return out


def _breadth_anchor_times() -> dict[str, float]:
    now = time.time()
    if now - float(_BREADTH_ANCHOR_CACHE["ts"]) < _BREADTH_ANCHOR_TTL_S:
        cached = _BREADTH_ANCHOR_CACHE["value"]
        return cached if isinstance(cached, dict) else {}
    value = _read_breadth_anchor_times()
    _BREADTH_ANCHOR_CACHE["ts"] = now
    _BREADTH_ANCHOR_CACHE["value"] = value
    return value


def _breadth_panel(raw: dict) -> dict:
    """优先用主进程快照；旧进程没写这个字段时，用研究库占比加持仓账上的锚。"""
    from core.config import Config
    from core.market_regime import (
        attach_breadth_anchor_times, attach_breadth_quotes, breadth_view,
        quotes_from_pool_rows,
    )

    existing = raw.get("breadth") if isinstance(raw.get("breadth"), dict) else None
    if existing and existing.get("regime"):
        view = existing
    else:
        cfg = Config()
        view = breadth_view(
            _latest_market_breadth(),
            _breadth_ladder_on_disk(),
            enabled=bool(cfg.live_breadth_gate_enabled),
            enter_ratio=float(cfg.live_breadth_max_down_ratio),
            release_ratio=float(cfg.live_breadth_release_ratio),
            step_pct=float(cfg.live_breadth_step_pct),
            max_age_s=float(cfg.live_breadth_max_age_s),
            now=time.time(),
        )
        view["source"] = "series"
    symbols = view.get("symbols") if isinstance(view, dict) else None
    missing = any(
        isinstance(row, dict) and not row.get("anchored_at")
        for row in (symbols or [])
    )
    if missing:
        view = attach_breadth_anchor_times(view, _breadth_anchor_times())
    return attach_breadth_quotes(
        view, quotes_from_pool_rows(raw.get("warmup"), raw.get("crash")),
    )


def api_cockpit(qs: dict) -> dict:
    """主驾驶舱快照。默认是心跳；album=1 才带真钱微观正文。"""
    raw, err = _read_json(_COCKPIT_FILE)
    if err:
        return {
            "ok": False,
            "error": err,
            "stale": True,
            "age_sec": None,
            "hint": "主进程未写 cockpit.json（确认已启动且含 cockpit 协程）",
            "server_runtime": _server_runtime_status(None, age_sec=None, stale=True),
        }
    ts = float(raw.get("ts") or 0)
    age = time.time() - ts if ts else None
    stale = age is None or age > _STALE_SEC
    healthy = bool(raw.get("healthy")) and not stale
    raw = {**raw, "live_micro": _live_micro_view(raw, include_body=_album_requested(qs))}
    raw.pop("paper_shadow", None)
    try:
        books = _recent_live_close_books(limit=20)
        # 兼容旧客户端的分组字段。现行账本每组只有一条实盘记录。
        groups = [
            {
                "symbol": row["symbol"],
                "candidate_id": row["candidate_id"],
                "closed_at": row["closed_at"],
                "live": row,
                "paper": None,
                "research_px_atr": None,
            }
            for row in books
        ]
        raw = {**raw, "close_books": books, "close_book_groups": groups}
    except Exception:
        pass
    try:
        raw = {**raw, "breadth": _breadth_panel(raw)}
    except Exception:
        pass
    return {
        "ok": True,
        "error": None,
        "stale": stale,
        "age_sec": round(age, 1) if age is not None else None,
        "healthy": healthy,
        "snapshot": raw,
        "server_runtime": _server_runtime_status(raw, age_sec=age, stale=stale),
    }


def api_radar(_qs: dict) -> dict:
    raw, err = _read_json(_COCKPIT_FILE)
    if err:
        return {
            "ok": False, "error": err, "warmup": [], "crash": [],
            "shadow_elastic": [],
        }
    return {
        "ok": True,
        "error": None,
        "dual_pool": raw.get("dual_pool"),
        "warmup_size": raw.get("warmup_size"),
        "crash_size": raw.get("crash_size"),
        "watchlist_size": raw.get("watchlist_size"),
        "radar_active": raw.get("radar_active"),
        "radar_coin_count": raw.get("radar_coin_count"),
        "radar_last_alert": raw.get("radar_last_alert"),
        "warmup": raw.get("warmup") or [],
        "crash": raw.get("crash") or [],
        "watchlist": raw.get("watchlist") or [],
        "pool_effective_config": raw.get("pool_effective_config") or {},
        "pool_shadow": raw.get("pool_shadow") or {},
        "shadow_elastic": raw.get("shadow_elastic") or [],
        "ts": raw.get("ts"),
    }


def api_risk(_qs: dict) -> dict:
    raw, err = _read_json(_COCKPIT_FILE)
    if err:
        return {"ok": False, "error": err, "risk": {}}
    return {
        "ok": True,
        "error": None,
        "risk": raw.get("risk") or {},
        "sl_coverage": raw.get("sl_coverage") or {},
        "positions": raw.get("positions") or [],
        "regime": raw.get("regime"),
        "startup_ready": raw.get("startup_ready", raw.get("trading_ready")),
        "trading_ready": raw.get("trading_ready"),
        "readiness_reason": raw.get("readiness_reason"),
        "oms": raw.get("oms") or {},
        "data_freshness": raw.get("data_freshness") or {},
        "data_eligibility": raw.get("data_eligibility") or {},
        "queues": raw.get("queues") or {},
        "alerts": raw.get("alerts") or [],
        "manual_entry_paused": bool(raw.get("manual_entry_paused")),
        "market_feed_ok": raw.get("market_feed_ok", True) is not False,
        "market_feed_reason": raw.get("market_feed_reason") or "",
        "breadth": raw.get("breadth") if isinstance(raw.get("breadth"), dict) else None,
        "btc_pct_24h": raw.get("btc_pct_24h"),
        "ts": raw.get("ts"),
    }


def api_breadth_series(qs: dict) -> dict:
    """下跌币数时序。库里没有 down_count 时用占比乘样本数。"""
    try:
        hours = float((qs.get("hours") or ["24"])[0])
    except (TypeError, ValueError, IndexError):
        hours = 24.0
    hours = min(48.0, max(0.5, hours))
    since = time.time() - hours * 3600.0
    if not os.path.isfile(_DB_PATH):
        return {"ok": True, "hours": hours, "points": []}
    try:
        conn = sqlite3.connect(f"file:{_DB_PATH}?mode=ro", uri=True, timeout=2)
        conn.row_factory = sqlite3.Row
        cols = {row[1] for row in conn.execute("PRAGMA table_info(market_context_series)")}
        select_count = ", down_count" if "down_count" in cols else ""
        btc_sql = ", btc_24h_pct" if "btc_24h_pct" in cols else ""
        px_sql = ", btc_last_price" if "btc_last_price" in cols else ""
        rows = conn.execute(
            "SELECT created_ts_s, market_down_ratio, market_breadth_sample"
            f"{select_count}{btc_sql}{px_sql} FROM market_context_series "
            "WHERE created_ts_s >= ? ORDER BY created_ts_s",
            (since,),
        ).fetchall()
        conn.close()
    except Exception as exc:
        return {"ok": False, "error": str(exc), "hours": hours, "points": []}
    points = []
    for row in rows:
        ratio = row["market_down_ratio"]
        sample = row["market_breadth_sample"]
        count = row["down_count"] if "down_count" in cols else None
        if count is None and ratio is not None and sample:
            count = int(round(float(ratio) * int(sample)))
        if count is None:
            continue
        btc = row["btc_24h_pct"] if "btc_24h_pct" in cols else None
        px = row["btc_last_price"] if "btc_last_price" in cols else None
        points.append({
            "ts": float(row["created_ts_s"]),
            "down_count": int(count),
            "sample_count": int(sample) if sample is not None else None,
            "down_ratio": float(ratio) if ratio is not None else None,
            "btc_24h_pct": float(btc) if btc is not None else None,
            "btc_last_price": float(px) if px else None,
        })
    return {"ok": True, "hours": hours, "points": points}


def api_shadow(qs: dict) -> dict:
    conn = _db()
    if conn is None:
        return {"items": [], "total": 0, "note": "研究数据库尚未生成（RESEARCH_TELEMETRY_ENABLED 未运行）"}
    limit = min(int((qs.get("limit") or ["300"])[0]), 2000)
    columns = _candidate_columns(conn)
    created_col = "created_ts_s" if "created_ts_s" in columns else "created_ts"
    where, args = _candidate_scope(qs, columns)
    if qs.get("decision"):
        where.append("decision=?"); args.append(qs["decision"][0])
    if qs.get("reject"):
        where.append("reject_reason=?"); args.append(qs["reject"][0])
    if qs.get("symbol"):
        where.append("symbol=?"); args.append(qs["symbol"][0])
    if qs.get("candidate_id"):
        where.append("candidate_id=?"); args.append(qs["candidate_id"][0])
    clause = (" WHERE " + " AND ".join(where)) if where else ""
    total = conn.execute(f"SELECT COUNT(*) c FROM candidates{clause}", args).fetchone()["c"]
    rows = conn.execute(
        f"SELECT * FROM candidates{clause} ORDER BY {created_col} DESC LIMIT ?", args + [limit]
    ).fetchall()
    conn.close()
    return {"items": [_row_to_dict(r) for r in rows], "total": total}


def _shadow_passed(decision: str | None) -> bool:
    """正式口径：emitted/paper_trading；兼容旧数据 dry_run/taken。"""
    return (decision or "") in ("emitted", "paper_trading", "dry_run", "taken")


_EXIT_PRIMARY = "live"
_EXIT_PRIMARY_FALLBACKS = ("live", "w30_atr", "w30_hs", "w60_atr", "w60_hs")


def _parse_exit_state(row: sqlite3.Row) -> dict | None:
    raw = _row_get(row, "shadow_exit_variants_json")
    if isinstance(raw, str) and raw:
        try:
            raw = json.loads(raw)
        except Exception:
            return None
    return raw if isinstance(raw, dict) else None


def _resolve_exit_primary(state: dict | None, primary: str = _EXIT_PRIMARY) -> str:
    if not isinstance(state, dict):
        return primary
    variants = state.get("variants") if isinstance(state.get("variants"), dict) else {}
    preferred = str(state.get("primary") or primary)
    if preferred in variants:
        return preferred
    for name in _EXIT_PRIMARY_FALLBACKS:
        if name in variants:
            return name
    return primary


def _exit_metrics_for_group(group: list, primary: str = _EXIT_PRIMARY) -> dict:
    path_complete_n = 0
    exit_returns: list[float] = []
    for row in group:
        state = _parse_exit_state(row)
        if not state or not state.get("path_complete"):
            continue
        path_complete_n += 1
        resolved = _resolve_exit_primary(state, primary)
        variant = (state.get("variants") or {}).get(resolved) or {}
        if variant.get("exit_reason") is not None and variant.get("exit_return") is not None:
            exit_returns.append(float(variant["exit_return"]))
    return {
        "path_complete_n": path_complete_n,
        "primary_exit_n": len(exit_returns),
        "avg_primary_exit_return": (
            round(sum(exit_returns) / len(exit_returns), 6) if exit_returns else None
        ),
    }


def api_shadow_summary(qs: dict) -> dict:
    conn = _db()
    if conn is None:
        return {"groups": [], "overall": {"total": 0, "taken": 0, "rejected": 0, "win_threshold_1h": _WIN_1H},
                "by_decision": [], "by_reject": [], "note": "shadow.db 尚未生成",
                "sample_insufficient": True}
    columns = _candidate_columns(conn)
    where, args = _candidate_scope(qs, columns)
    clause = (" WHERE " + " AND ".join(where)) if where else ""
    rows = conn.execute(f"SELECT * FROM candidates{clause}", args).fetchall()

    def bucket(key_fn, source=None):
        groups: dict[str, list] = {}
        for r in (rows if source is None else source):
            groups.setdefault(key_fn(r), []).append(r)
        out = []
        for key, g in sorted(groups.items(), key=lambda kv: -len(kv[1])):
            def metric(row, canonical: str, legacy: str):
                value = _row_get(row, canonical)
                legacy_value = _row_get(row, legacy)
                if value is None or (value == 0 and legacy_value not in (None, 0)):
                    return legacy_value
                return value
            evaluable = [
                r for r in g
                if metric(r, "forward_return_1h_ratio", "ret_1h") is not None
            ]
            # “1h 内涨/跌过阈值”是路径问题，必须看方向归一后的 MFE，不是恰好 1h 的点收益。
            wins = sum(
                1 for r in evaluable
                if (metric(r, "max_favorable_excursion_ratio", "mfe") or 0) >= _WIN_1H
            )
            first_known = [r for r in evaluable if _row_get(r, "first_extreme")]
            first_favorable = sum(
                1 for r in first_known if _row_get(r, "first_extreme") == "up"
            )
            first_threshold_known = [
                r for r in evaluable if _row_get(r, "first_threshold_cross")
            ]
            favorable_first = sum(
                1 for r in first_threshold_known
                if _row_get(r, "first_threshold_cross") == "favorable"
            )
            touch_rate = round(wins / len(evaluable), 4) if evaluable else None
            touch_ci_low, touch_ci_high = _wilson_ci95(wins, len(evaluable))
            avg_ret_1h, ret_ci_low, ret_ci_high = _mean_ci95([
                metric(r, "forward_return_1h_ratio", "ret_1h") for r in evaluable
            ])
            created_values = [
                _row_get(r, "created_ts_s") or _row_get(r, "created_ts")
                for r in evaluable
            ]
            out.append({
                "key": key,
                "count": len(g),
                "evaluable": len(evaluable),
                "avg_ret_5m": _avg([
                    metric(r, "forward_return_5m_ratio", "ret_5m") for r in g
                ]),
                "avg_ret_1h": avg_ret_1h,
                "avg_ret_1h_ci95_low": ret_ci_low,
                "avg_ret_1h_ci95_high": ret_ci_high,
                "avg_mfe": _avg([
                    metric(r, "max_favorable_excursion_ratio", "mfe") for r in evaluable
                ]),
                "avg_mae": _avg([
                    metric(r, "max_adverse_excursion_ratio", "mae") for r in evaluable
                ]),
                "touch_rate_1h": touch_rate,
                "touch_rate_1h_ci95_low": touch_ci_low,
                "touch_rate_1h_ci95_high": touch_ci_high,
                "should_pass_rate": touch_rate,
                "first_favorable_rate": (
                    round(first_favorable / len(evaluable), 4) if evaluable else None
                ),
                "first_extreme_known_count": len(first_known),
                "first_extreme_neutral_count": len(evaluable) - len(first_known),
                "first_favorable_conditional_rate": (
                    round(first_favorable / len(first_known), 4) if first_known else None
                ),
                "first_threshold_known_count": len(first_threshold_known),
                "favorable_before_adverse_rate": (
                    round(favorable_first / len(first_threshold_known), 4)
                    if first_threshold_known else None
                ),
                "symbol_count": len({r["symbol"] for r in evaluable if r["symbol"]}),
                "event_hour_count": len({
                    int(float(ts) // 3600) for ts in created_values if ts is not None
                }),
                **_exit_metrics_for_group(g),
            })
        return out

    path_complete_all = sum(
        1 for r in rows if (_parse_exit_state(r) or {}).get("path_complete")
    )
    taken = [r for r in rows if _shadow_passed(r["decision"])]
    rejected = [r for r in rows if (r["decision"] or "") == "rejected"]
    admitted = [r for r in rows if (r["decision"] or "") == "admitted"]
    evaluable_all = [
        r for r in rows
        if (_row_get(r, "forward_return_1h_ratio") is not None or r["ret_1h"] is not None)
    ]
    # 漏斗聚合：用已筛选 candidates 的 id 集合做 IN 查询。
    # 旧实现用 correlated EXISTS，在 strategy 过滤时可达数秒～超时，导致观测诊断一直「加载中」。
    try:
        candidate_ids = sorted({
            str(r["candidate_id"])
            for r in rows
            if r["candidate_id"] not in (None, "")
        })
        discovery_ids = sorted({
            str(_row_get(r, "discovery_id"))
            for r in rows
            if _row_get(r, "discovery_id") not in (None, "")
        })
        funnel_parts: list[str] = []
        funnel_query_args: list = []
        if candidate_ids:
            funnel_parts.append(
                f"f.candidate_id IN ({','.join('?' for _ in candidate_ids)})"
            )
            funnel_query_args.extend(candidate_ids)
        if discovery_ids:
            funnel_parts.append(
                f"(f.discovery_id IS NOT NULL AND f.discovery_id!='' "
                f"AND f.discovery_id IN ({','.join('?' for _ in discovery_ids)}))"
            )
            funnel_query_args.extend(discovery_ids)
        funnel_scope_sql = " OR ".join(funnel_parts) if funnel_parts else "0"

        requested_strategy = normalize_strategy_id(
            (qs.get("strategy") or [""])[0]
        )
        funnel_rows = conn.execute(
            "SELECT f.stage,f.decision,COUNT(*) n FROM funnel_events f "
            f"WHERE {funnel_scope_sql} "
            "GROUP BY f.stage,f.decision ORDER BY MIN(f.id)",
            funnel_query_args,
        ).fetchall() if funnel_scope_sql != "0" else []

        # 未关联计数：全表 LEFT 语义，避免 correlated NOT EXISTS
        all_cids = {
            str(r[0])
            for r in conn.execute(
                "SELECT candidate_id FROM candidates "
                "WHERE candidate_id IS NOT NULL AND candidate_id!=''"
            ).fetchall()
        }
        all_dids = {
            str(r[0])
            for r in conn.execute(
                "SELECT discovery_id FROM candidates "
                "WHERE discovery_id IS NOT NULL AND discovery_id!=''"
            ).fetchall()
        }
        unlinked_count_sql = "SELECT COUNT(*) FROM funnel_events f WHERE 1=1"
        unlinked_count_args: list = []
        if all_cids:
            unlinked_count_sql += (
                f" AND (f.candidate_id IS NULL OR f.candidate_id='' "
                f"OR f.candidate_id NOT IN ({','.join('?' for _ in all_cids)}))"
            )
            unlinked_count_args.extend(sorted(all_cids))
        if all_dids:
            unlinked_count_sql += (
                f" AND (f.discovery_id IS NULL OR f.discovery_id='' "
                f"OR f.discovery_id NOT IN ({','.join('?' for _ in all_dids)}))"
            )
            unlinked_count_args.extend(sorted(all_dids))
        version_scoped = any(
            qs.get(key)
            for key in ("config_hash", "config_hash_schema", "code_version")
        )
        if version_scoped:
            # funnel_events 历史表没有独立版本列；版本筛选时不能拿全表数字冒充。
            unlinked_funnel_count = None
            unlinked_funnel_scope = "unavailable_for_versioned_scope"
        else:
            if requested_strategy and requested_strategy != "all":
                unlinked_count_sql += " AND f.strategy=?"
                unlinked_count_args.append(requested_strategy)
            for query_key, op in (("from_ts_s", ">="), ("to_ts_s", "<=")):
                if not qs.get(query_key):
                    continue
                try:
                    value = float(qs[query_key][0])
                except (TypeError, ValueError):
                    continue
                unlinked_count_sql += f" AND f.created_ts{op}?"
                unlinked_count_args.append(value)
            unlinked_funnel_count = int(
                conn.execute(unlinked_count_sql, unlinked_count_args).fetchone()[0]
            )
            unlinked_funnel_scope = "strategy_and_time"
    except sqlite3.OperationalError:
        funnel_rows = []
        unlinked_funnel_count = None
        unlinked_funnel_scope = "unavailable"
    config_schemas = {
        (
            _row_get(row, "config_hash_schema")
            or ("legacy_full_cfg" if row["config_hash"] else "unversioned")
        )
        for row in rows
    }
    mixed_config_schemas = len(config_schemas) > 1
    conn.close()
    return {
        "overall": {
            "total": len(rows),
            "taken": len(taken),
            "signal_emitted": sum(1 for r in rows if (r["decision"] or "") == "emitted"),
            "paper_trading": sum(1 for r in rows if (r["decision"] or "") in ("paper_trading", "dry_run")),
            "rejected": len(rejected),
            "admitted": len(admitted),
            "win_threshold_1h": _WIN_1H,
            "evaluable": len(evaluable_all),
            "path_complete_n": path_complete_all,
        },
        "by_decision": bucket(lambda r: r["decision"] or "unknown"),
        "by_strategy": bucket(
            lambda r: normalize_strategy_id(_row_get(r, "strategy_id") or r["strategy"])
        ),
        "by_config": bucket(lambda r: r["config_hash"] or "legacy"),
        "by_config_hash_schema": bucket(
            lambda r: (
                _row_get(r, "config_hash_schema")
                or ("legacy_full_cfg" if r["config_hash"] else "unversioned")
            )
        ),
        "by_code_version": bucket(
            lambda r: (_row_get(r, "code_version") or "legacy")
        ),
        "by_reject": bucket(
            lambda r: r["reject_reason"] or (
                "(passed/无拒因)" if _shadow_passed(r["decision"])
                else "(admitted/无拒因)" if (r["decision"] or "") == "admitted"
                else "(unknown)"
            ),
            taken + rejected + admitted,
        ),
        "funnel": [dict(r) for r in funnel_rows],
        "funnel_unlinked_count": unlinked_funnel_count,
        "funnel_unlinked_scope": unlinked_funnel_scope,
        "inference_blocked": mixed_config_schemas,
        "warnings": (
            ["检测到多种 config_hash_schema；禁止混并形成收益结论"]
            if mixed_config_schemas else []
        ),
        "sample_insufficient": len(evaluable_all) < 20,
        "runtime_versions": _runtime_versions_payload(),
    }


def api_shadow_components(qs: dict) -> dict:
    conn = _db()
    if conn is None:
        return {"components": [], "note": "shadow.db 尚未生成", "sample_insufficient": True}
    strategy = normalize_strategy_id((qs.get("strategy") or ["r45"])[0])
    config_value = (qs.get("config_hash") or [""])[0]
    columns = _candidate_columns(conn)
    scoped_qs = {key: list(value) for key, value in qs.items()}
    scoped_qs.setdefault("strategy", ["r45"])
    where, args = _candidate_scope(scoped_qs, columns)
    select = [
        "base_v4_components" if "base_v4_components" in columns else "NULL AS base_v4_components",
        "v5_components" if "v5_components" in columns else "NULL AS v5_components",
        "v4_components",
        "forward_return_1h_ratio" if "forward_return_1h_ratio" in columns else "NULL AS forward_return_1h_ratio",
        "ret_1h", "decision",
    ]
    rows = conn.execute(
        "SELECT " + ",".join(select) + " FROM candidates WHERE " + " AND ".join(where), args,
    ).fetchall()
    conn.close()
    agg: dict[str, dict] = {}
    for r in rows:
        comps = {}
        for field in ("base_v4_components", "v5_components"):
            raw = r[field]
            if not raw:
                continue
            try:
                comps.update(json.loads(raw))
            except Exception:
                continue
        if not comps and r["v4_components"]:
            try:
                comps = json.loads(r["v4_components"])
            except Exception:
                comps = {}
        for name, val in comps.items():
            if not isinstance(val, (int, float)):
                continue
            a = agg.setdefault(name, {"vals": [], "rets": []})
            a["vals"].append(val)
            forward_1h = r["forward_return_1h_ratio"]
            if forward_1h is None:
                forward_1h = r["ret_1h"]
            if forward_1h is not None:
                a["rets"].append((val, forward_1h))
    out = []
    for name, a in agg.items():
        pairs = a["rets"]
        corr = None
        if len(pairs) >= 20:
            xs = [float(p[0]) for p in pairs]
            ys = [float(p[1]) for p in pairs]
            mx, my = sum(xs) / len(xs), sum(ys) / len(ys)
            cov = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
            vx = sum((x - mx) ** 2 for x in xs)
            vy = sum((y - my) ** 2 for y in ys)
            if vx > 0 and vy > 0:
                corr = round(cov / ((vx * vy) ** 0.5), 4)
        out.append({
            "name": name,
            "count": len(a["vals"]),
            "avg": _avg(a["vals"]),
            "min": round(min(a["vals"]), 4) if a["vals"] else None,
            "max": round(max(a["vals"]), 4) if a["vals"] else None,
            "ret_1h_corr": corr,
            "evaluable": len(pairs),
        })
    out.sort(key=lambda x: -(abs(x["avg"]) if x["avg"] is not None else 0))
    evaluable = sum(
        1 for r in rows
        if r["forward_return_1h_ratio"] is not None or r["ret_1h"] is not None
    )
    return {
        "components": out, "strategy": strategy, "config_hash": config_value or None,
        "sample_insufficient": evaluable < 20,
    }


def _research_period_stats(conn: sqlite3.Connection, qs: dict) -> dict:
    """返回一个研究时间段的链路计数；只读，不推断缺失事件。"""
    columns = _candidate_columns(conn)
    where, args = _candidate_scope(qs, columns)
    clause = (" WHERE " + " AND ".join(where)) if where else ""
    optional_counts = {
        "order_submitted": "order_submitted_ts_s",
        "filled": "filled_ts_s",
        "position_opened": "position_opened_ts_s",
    }
    expressions = [
        "COUNT(*) AS candidate_count",
        "SUM(CASE WHEN decision='emitted' THEN 1 ELSE 0 END) AS signal_emitted_count",
        "SUM(CASE WHEN decision='rejected' THEN 1 ELSE 0 END) AS rejected_count",
    ]
    for alias, column in optional_counts.items():
        expressions.append(
            f"SUM(CASE WHEN {column} IS NOT NULL THEN 1 ELSE 0 END) AS {alias}_count"
            if column in columns else f"0 AS {alias}_count"
        )
    row = conn.execute(
        f"SELECT {', '.join(expressions)} FROM candidates{clause}", args
    ).fetchone()
    reject_where = list(where) + [
        "decision='rejected'",
        "reject_reason IS NOT NULL",
        "reject_reason!=''",
    ]
    reject_clause = " WHERE " + " AND ".join(reject_where)
    rejects = conn.execute(
        "SELECT COALESCE(NULLIF(reject_reason,''),'(无拒因)') reason,COUNT(*) n "
        f"FROM candidates{reject_clause} "
        "GROUP BY reject_reason ORDER BY n DESC LIMIT 3",
        args,
    ).fetchall()
    result = {key: int(row[key] or 0) for key in row.keys()}
    result["top_rejects"] = [dict(item) for item in rejects]
    return result


def api_research_diagnostics(qs: dict) -> dict:
    """研究链路健康、最近活动、空状态诊断和相邻周期对比。"""
    cockpit = api_cockpit({})
    snapshot = cockpit.get("snapshot") or {}
    cockpit_health = {
        key: cockpit.get(key)
        for key in ("ok", "error", "stale", "age_sec", "healthy")
    }
    conn = _db()
    if conn is None:
        return {
            "ok": False,
            "error": "研究数据库尚未生成",
            "cockpit": cockpit_health,
            "current": {},
            "previous": None,
            "last_activity": {},
            "diagnosis": ["research_database_missing"],
            "unlinked_events": [],
        }

    current = _research_period_stats(conn, qs)
    comparison_qs = None
    if qs.get("from_ts_s"):
        try:
            from_ts_s = float(qs["from_ts_s"][0])
            to_ts_s = float((qs.get("to_ts_s") or [time.time()])[0])
            duration_s = max(1.0, to_ts_s - from_ts_s)
            comparison_qs = {
                key: list(value) for key, value in qs.items()
                if key not in ("from_ts_s", "to_ts_s")
            }
            comparison_qs["from_ts_s"] = [str(from_ts_s - duration_s)]
            comparison_qs["to_ts_s"] = [str(from_ts_s)]
        except (TypeError, ValueError):
            comparison_qs = None
    previous = _research_period_stats(conn, comparison_qs) if comparison_qs else None

    unfiltered_qs = {
        key: list(value) for key, value in qs.items()
        if key not in (
            "from_ts_s", "to_ts_s", "config_hash",
            "config_hash_schema", "code_version",
        )
    }
    unfiltered_total = _research_period_stats(conn, unfiltered_qs)["candidate_count"]

    strategy_id = normalize_strategy_id((qs.get("strategy") or ["all"])[0]) or "all"
    event_where: list[str] = []
    event_args: list = []
    if strategy_id != "all":
        if strategy_id == "r45":
            event_where.append("lower(f.strategy) IN ('r45','yc4')")
        else:
            event_where.append("f.strategy=?")
            event_args.append(strategy_id)
    for key, op in (("from_ts_s", ">="), ("to_ts_s", "<=")):
        if qs.get(key):
            try:
                event_where.append(f"f.created_ts{op}?")
                event_args.append(float(qs[key][0]))
            except (TypeError, ValueError):
                pass
    version_scoped = any(
        qs.get(key)
        for key in ("config_hash", "config_hash_schema", "code_version")
    )
    if version_scoped:
        columns = _candidate_columns(conn)
        linked_where, linked_args = _candidate_scope(qs, columns, alias="c")
        link = (
            "(c.candidate_id=f.candidate_id OR "
            "(f.discovery_id IS NOT NULL AND f.discovery_id!='' "
            "AND c.discovery_id=f.discovery_id))"
        )
        if linked_where:
            link += " AND " + " AND ".join(linked_where)
        event_where.append(f"EXISTS(SELECT 1 FROM candidates c WHERE {link})")
        event_args.extend(linked_args)
    event_clause = (" WHERE " + " AND ".join(event_where)) if event_where else ""
    event_rows = conn.execute(
        "SELECT f.stage,f.decision,COUNT(*) n,MAX(f.created_ts) last_event_ts_s "
        f"FROM funnel_events f{event_clause} "
        "GROUP BY f.stage,f.decision ORDER BY MIN(f.id)",
        event_args,
    ).fetchall()
    last_event_ts_s = conn.execute(
        f"SELECT MAX(f.created_ts) FROM funnel_events f{event_clause}",
        event_args,
    ).fetchone()[0]

    columns = _candidate_columns(conn)
    candidate_where, candidate_args = _candidate_scope(qs, columns)
    candidate_clause = (
        " WHERE " + " AND ".join(candidate_where) if candidate_where else ""
    )
    created_col = "created_ts_s" if "created_ts_s" in columns else "created_ts"
    activity_expr = [f"MAX({created_col}) AS last_candidate_ts_s"]
    for alias, column in (
        ("last_signal_emitted_ts_s", "signal_emitted_ts_s"),
        ("last_order_submitted_ts_s", "order_submitted_ts_s"),
        ("last_filled_ts_s", "filled_ts_s"),
        ("last_position_opened_ts_s", "position_opened_ts_s"),
    ):
        activity_expr.append(
            f"MAX({column}) AS {alias}" if column in columns else f"NULL AS {alias}"
        )
    activity_row = conn.execute(
        f"SELECT {', '.join(activity_expr)} FROM candidates{candidate_clause}",
        candidate_args,
    ).fetchone()
    last_activity = dict(activity_row)
    last_activity["last_funnel_event_ts_s"] = last_event_ts_s

    if version_scoped:
        unlinked = []
        unlinked_scope = "unavailable_for_versioned_scope"
    else:
        unlinked_where = [
            "NOT EXISTS(SELECT 1 FROM candidates c "
            "WHERE c.candidate_id=f.candidate_id OR "
            "(f.discovery_id IS NOT NULL AND f.discovery_id!='' "
            "AND c.discovery_id=f.discovery_id))"
        ]
        unlinked_args: list = []
        if strategy_id != "all":
            unlinked_where.append("f.strategy=?")
            unlinked_args.append(strategy_id)
        for key, op in (("from_ts_s", ">="), ("to_ts_s", "<=")):
            if qs.get(key):
                try:
                    unlinked_where.append(f"f.created_ts{op}?")
                    unlinked_args.append(float(qs[key][0]))
                except (TypeError, ValueError):
                    pass
        unlinked = conn.execute(
            "SELECT f.id,f.candidate_id,f.discovery_id,f.symbol,f.strategy,"
            "f.stage,f.decision,f.reason,f.created_ts,f.context_json "
            "FROM funnel_events f WHERE "
            + " AND ".join(unlinked_where)
            + " ORDER BY f.created_ts DESC,f.id DESC LIMIT 12",
            unlinked_args,
        ).fetchall()
        unlinked_scope = "strategy_and_time"
    conn.close()
    unlinked_items = []
    for row in unlinked:
        item = dict(row)
        try:
            item["context"] = json.loads(item.pop("context_json") or "{}")
        except Exception:
            item["context"] = {}
        unlinked_items.append(item)

    writer = snapshot.get("research_writer") or {}
    micro = snapshot.get("research_microstructure") or {}
    diagnosis: list[str] = []
    if cockpit.get("stale"):
        diagnosis.append("main_heartbeat_stale")
    if snapshot and not snapshot.get("startup_ready", snapshot.get("trading_ready")):
        diagnosis.append("startup_not_ready")
    if writer.get("emergency_write_paused"):
        diagnosis.append("research_writer_paused")
    if (writer.get("dropped") or 0) > 0:
        diagnosis.append("research_writer_dropped")
    if (writer.get("write_failures") or 0) > 0:
        diagnosis.append("research_writer_failed")
    if current["candidate_count"] == 0:
        if unfiltered_total > 0 and (
            qs.get("from_ts_s") or qs.get("config_hash")
            or qs.get("config_hash_schema") or qs.get("code_version")
        ):
            diagnosis.append("scope_filters_hide_records")
        elif event_rows:
            diagnosis.append("events_without_candidates")
        else:
            diagnosis.append("no_detection_in_scope")

    return {
        "ok": True,
        "error": None,
        "strategy_id": strategy_id,
        "cockpit": cockpit_health,
        "runtime": {
            "startup_ready": snapshot.get("startup_ready", snapshot.get("trading_ready")),
            "manual_entry_paused": snapshot.get(
                "manual_entry_paused", snapshot.get("system_paused")
            ),
            "data_freshness": snapshot.get("data_freshness") or {},
            "research_writer": writer,
            "research_microstructure": micro,
            "queues": snapshot.get("queues") or {},
            "oms": snapshot.get("oms") or {},
        },
        "current": current,
        "previous": previous,
        "last_activity": last_activity,
        "funnel": [dict(row) for row in event_rows],
        "diagnosis": diagnosis,
        "unlinked_events": unlinked_items,
        "unlinked_events_scope": unlinked_scope,
    }


def api_research_lifecycle(qs: dict) -> dict:
    """按 candidate_id 或 discovery_id 展示完整有序链。"""
    candidate_id = (qs.get("candidate_id") or [""])[0].strip()
    discovery_id = (qs.get("discovery_id") or [""])[0].strip()
    if not candidate_id and not discovery_id:
        return {
            "ok": False, "error": "candidate_id 或 discovery_id 必填",
            "candidates": [], "events": [],
        }
    conn = _db()
    if conn is None:
        return {"ok": False, "error": "研究数据库尚未生成", "candidates": [], "events": []}
    columns = _candidate_columns(conn)
    if discovery_id and "discovery_id" not in columns:
        conn.close()
        return {
            "ok": False, "error": "旧研究库尚无 discovery_id 字段",
            "candidates": [], "events": [],
        }
    lookup_col = "discovery_id" if discovery_id else "candidate_id"
    lookup_value = discovery_id or candidate_id
    candidates = conn.execute(
        f"SELECT * FROM candidates WHERE {lookup_col}=? ORDER BY created_ts,id",
        (lookup_value,),
    ).fetchall()
    try:
        event_columns = {
            row[1] for row in conn.execute("PRAGMA table_info(funnel_events)").fetchall()
        }
        event_lookup_col = (
            "discovery_id" if discovery_id and "discovery_id" in event_columns
            else "candidate_id"
        )
        events = conn.execute(
            f"SELECT * FROM funnel_events WHERE {event_lookup_col}=? ORDER BY created_ts,id",
            (lookup_value,),
        ).fetchall()
    except sqlite3.OperationalError:
        events = []
    conn.close()
    event_items = []
    for row in events:
        item = dict(row)
        raw_context = item.get("context_json")
        if raw_context:
            try:
                item["context"] = json.loads(raw_context)
            except Exception:
                item["context"] = {}
        event_items.append(item)
    return {
        "ok": True,
        "candidate_id": candidate_id or None,
        "discovery_id": discovery_id or None,
        "candidates": [_row_to_dict(row) for row in candidates],
        "events": event_items,
    }


def api_research_microstructure(qs: dict) -> dict:
    """按一次发现或候选 episode 读取微观帧；禁止无条件扫全表。"""
    candidate_id = (qs.get("candidate_id") or [""])[0].strip()
    discovery_id = (qs.get("discovery_id") or [""])[0].strip()
    if not candidate_id and not discovery_id:
        return {
            "ok": False, "error": "candidate_id 或 discovery_id 必填",
            "items": [], "total": 0,
        }
    try:
        requested_limit = int((qs.get("limit") or ["500"])[0])
    except (TypeError, ValueError):
        requested_limit = 500
    limit = min(max(requested_limit, 1), 1000)
    conn = _db()
    if conn is None:
        return {"ok": False, "error": "研究数据库尚未生成", "items": [], "total": 0}
    table_exists = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='microstructure_frames'"
    ).fetchone()
    if not table_exists:
        conn.close()
        return {
            "ok": True, "error": None, "items": [], "total": 0,
            "note": "等待微观研究首次启动",
        }
    lookup_col = "discovery_id" if discovery_id else "candidate_id"
    lookup_value = discovery_id or candidate_id
    total = int(conn.execute(
        f"SELECT COUNT(*) FROM microstructure_frames WHERE {lookup_col}=?",
        (lookup_value,),
    ).fetchone()[0])
    rows = conn.execute(
        f"SELECT * FROM microstructure_frames WHERE {lookup_col}=? "
        "ORDER BY frame_end_ts_ms DESC,id DESC LIMIT ?",
        (lookup_value, limit),
    ).fetchall()
    conn.close()
    items = []
    for row in rows:
        item = dict(row)
        try:
            item["valid_windows"] = json.loads(item.get("valid_windows_json") or "{}")
        except Exception:
            item["valid_windows"] = {}
        items.append(item)
    return {
        "ok": True,
        "error": None,
        "candidate_id": candidate_id or None,
        "discovery_id": discovery_id or None,
        "items": items,
        "total": total,
        "limit": limit,
    }


def api_research_microstructure_health(_qs: dict) -> dict:
    """读取主进程心跳中的微观采集健康状态，不扫描微观大表。"""
    raw, err = _read_json(_COCKPIT_FILE)
    health = (raw or {}).get("research_microstructure") or {}
    db_bytes = sum(
        os.path.getsize(path) if os.path.exists(path) else 0
        for path in (_DB_PATH, f"{_DB_PATH}-wal", f"{_DB_PATH}-shm")
    )
    return {
        "ok": err is None,
        "error": err,
        "health": health,
        "writer": (raw or {}).get("research_writer") or {},
        "database_bytes": db_bytes,
        "database_mib": round(db_bytes / 1024 / 1024, 2),
        "ts": (raw or {}).get("ts"),
    }


_WALL_KIND_KEYS = (
    "appeared", "pulled", "eaten", "flicker", "iceberg", "layering",
    "bait_confirmed", "bait_failed",
)
_WALL_RAW_DETAIL_KEYS = frozenset({"bids", "asks", "book", "depth", "raw"})
_WALL_EVENT_ROW_LIMIT = 800
_WALL_NOTE = (
    "挂单墙事件账本只研究、不进开单门。"
    "公开 L2 没有订单号，假墙是价档代理。"
    "引诱成立须看满 5 秒、反向金额过门、价离开墙、按墙附近成交；掉出前 20 档不送引诱；一笔成交只记最厚的一档。"
    "tape_notional=0 时 size_to_fill 无意义。"
)


def _wall_block_events(
    conn: sqlite3.Connection,
    since_ts_s: float,
    *,
    symbol: str = "",
    limit: int = 500_000,
    newest: bool = False,
) -> tuple[list[dict], bool]:
    """读取 v5 压缩事件块；返回(items, 是否达到上限)。

    newest=True 从最新块往回取。热门币 6 小时事件远超 limit 时，
    若仍从旧块正向截断，页面会停在窗口开头（例如停在 17:16）。
    """
    exists = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='wall_event_blocks'"
    ).fetchone()
    if not exists:
        return [], False
    order_sql = "id DESC" if newest else "id ASC"
    rows = conn.execute(
        "SELECT payload FROM wall_event_blocks "
        f"WHERE end_ts_s>=? AND feature_version=? ORDER BY {order_sql}",
        (float(since_ts_s), WALL_FEATURE_VERSION),
    ).fetchall()
    out: list[dict] = []
    cap = max(1, int(limit))
    for row in rows:
        try:
            values = json.loads(zlib.decompress(bytes(row[0])).decode("utf-8"))
        except Exception:
            continue
        matched: list[dict] = []
        for item in values if isinstance(values, list) else []:
            if float(item.get("ts_s") or 0.0) < since_ts_s:
                continue
            if symbol and str(item.get("symbol") or "") != symbol:
                continue
            matched.append(item)
        iterable = reversed(matched) if newest else matched
        for item in iterable:
            out.append(item)
            if len(out) >= cap:
                if newest:
                    out.reverse()
                return out, True
    if newest:
        out.reverse()
    return out, False


def _pool_symbol_names(items) -> list[str]:
    out: list[str] = []
    for item in items or []:
        if isinstance(item, str) and item.strip():
            out.append(item.strip())
        elif isinstance(item, dict):
            symbol = str(item.get("symbol") or item.get("sym") or "").strip()
            if symbol:
                out.append(symbol)
    return list(dict.fromkeys(out))


def _wall_hours(qs: dict, default: int = 6) -> int:
    try:
        hours = int((qs.get("hours") or [str(default)])[0])
    except (TypeError, ValueError):
        hours = default
    return max(1, min(hours, 24))


def _wall_since_ts_s(qs: dict, hours: int) -> float:
    if qs.get("from_ts_s"):
        try:
            return float(qs["from_ts_s"][0])
        except (TypeError, ValueError):
            pass
    return time.time() - hours * 3600.0


def _wall_safe_details(raw) -> dict:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw or "{}")
        except Exception:
            raw = {}
    if not isinstance(raw, dict):
        return {}
    out = {}
    for key, value in raw.items():
        if key in _WALL_RAW_DETAIL_KEYS:
            continue
        if isinstance(value, (int, float, str, bool)) or value is None:
            out[key] = value
        elif isinstance(value, (list, tuple)) and all(
            isinstance(x, (int, float, str)) for x in list(value)[:12]
        ):
            out[key] = list(value)[:12]
    tape = float(out.get("tape_notional") or 0)
    fill = out.get("size_to_fill")
    if isinstance(fill, (int, float)) and (tape <= 0 or fill > 1000):
        out["size_to_fill"] = None
        out["size_to_fill_unusable"] = 1
    return out


def api_research_wall_ledger(qs: dict) -> dict:
    """挂单墙研究摘要：心跳 + 近窗按币计数。禁止无条件扫全表。"""
    hours = _wall_hours(qs)
    since_ts_s = _wall_since_ts_s(qs, hours)
    cockpit, cockpit_err = _read_json(_COCKPIT_FILE)
    health = (cockpit or {}).get("research_wall_ledger") or {}
    warmup = _pool_symbol_names((cockpit or {}).get("warmup"))
    crash = _pool_symbol_names((cockpit or {}).get("crash"))
    empty = {
        "ok": cockpit_err is None,
        "error": cockpit_err,
        "note": _WALL_NOTE,
        "hours": hours,
        "since_ts_s": since_ts_s,
        "health": health,
        "watched": {"warmup_top": warmup, "crash": crash},
        "kinds": {k: 0 for k in _WALL_KIND_KEYS},
        "symbols": [],
        "event_count": 0,
        "truncated": False,
    }
    conn = _db()
    if conn is None:
        return {**empty, "ok": False, "error": empty["error"] or "研究数据库尚未生成"}
    try:
        block_items, block_truncated = _wall_block_events(conn, since_ts_s)
        if block_items:
            kinds = {k: 0 for k in _WALL_KIND_KEYS}
            by_symbol: dict[str, dict] = {}
            for event in block_items:
                kind = str(event.get("event_kind") or "")
                if kind in kinds:
                    kinds[kind] += 1
                symbol = str(event.get("symbol") or "")
                if not symbol:
                    continue
                row = by_symbol.setdefault(symbol, {
                    "symbol": symbol, "n": 0,
                    "appeared": 0, "pulled": 0, "eaten": 0, "flicker": 0,
                    "iceberg": 0, "layering": 0, "bait_confirmed": 0, "bait_failed": 0,
                    "last_ts_s": None, "in_crash": 0, "warmup_rank": None, "watched": False,
                })
                row["n"] += 1
                if kind in _WALL_KIND_KEYS:
                    row[kind] += 1
                ts_s = float(event.get("ts_s") or 0.0)
                row["last_ts_s"] = max(float(row.get("last_ts_s") or 0.0), ts_s) or None
                row["in_crash"] = max(int(row.get("in_crash") or 0), int(event.get("in_crash") or 0))
                rank = event.get("warmup_rank")
                if rank is not None:
                    row["warmup_rank"] = min(int(row["warmup_rank"] or 9999), int(rank))
            watched = list(dict.fromkeys(crash + warmup))
            symbols = []
            for symbol in watched:
                item = by_symbol.pop(symbol, {
                    "symbol": symbol, "n": 0,
                    "appeared": 0, "pulled": 0, "eaten": 0, "flicker": 0,
                    "iceberg": 0, "layering": 0, "bait_confirmed": 0, "bait_failed": 0,
                    "last_ts_s": None, "in_crash": int(symbol in set(crash)),
                    "warmup_rank": (warmup.index(symbol) + 1) if symbol in warmup else None,
                    "watched": False,
                })
                item["watched"] = True
                symbols.append(item)
            leftovers = sorted(by_symbol.values(), key=lambda x: -int(x.get("n") or 0))
            return {
                **empty,
                "kinds": kinds,
                "symbols": symbols + leftovers[:20],
                "event_count": sum(kinds.values()),
                "truncated": block_truncated or len(leftovers) > 20,
                "storage": "compressed_blocks",
            }
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='wall_events'"
        ).fetchone()
        if not exists:
            return {**empty, "note": empty["note"] + " 等待墙账本首次写入。"}
        kind_rows = conn.execute(
            "SELECT event_kind, COUNT(*) FROM wall_events "
            "WHERE ts_s>=? AND feature_version=? "
            "GROUP BY event_kind",
            (since_ts_s, WALL_FEATURE_VERSION),
        ).fetchall()
        kinds = {k: 0 for k in _WALL_KIND_KEYS}
        for kind, count in kind_rows:
            if kind in kinds:
                kinds[kind] = int(count or 0)
        event_count = int(sum(kinds.values()))
        rows = conn.execute(
            "SELECT symbol,"
            " COUNT(*) AS n,"
            " SUM(event_kind='appeared') AS appeared,"
            " SUM(event_kind='pulled') AS pulled,"
            " SUM(event_kind='eaten') AS eaten,"
            " SUM(event_kind='flicker') AS flicker,"
            " SUM(event_kind='iceberg') AS iceberg,"
            " SUM(event_kind='layering') AS layering,"
            " SUM(event_kind='bait_confirmed') AS bait_confirmed,"
            " SUM(event_kind='bait_failed') AS bait_failed,"
            " MAX(ts_s) AS last_ts_s,"
            " MAX(in_crash) AS in_crash,"
            " MIN(CASE WHEN warmup_rank IS NULL THEN 9999 ELSE warmup_rank END) AS warmup_rank"
            " FROM wall_events"
            " WHERE ts_s>=? AND feature_version=?"
            " GROUP BY symbol"
            " ORDER BY n DESC"
            " LIMIT 40",
            (since_ts_s, WALL_FEATURE_VERSION),
        ).fetchall()
        by_symbol = {
            str(row["symbol"]): {
                "symbol": row["symbol"],
                "n": int(row["n"] or 0),
                "appeared": int(row["appeared"] or 0),
                "pulled": int(row["pulled"] or 0),
                "eaten": int(row["eaten"] or 0),
                "flicker": int(row["flicker"] or 0),
                "iceberg": int(row["iceberg"] or 0),
                "layering": int(row["layering"] or 0),
                "bait_confirmed": int(row["bait_confirmed"] or 0),
                "bait_failed": int(row["bait_failed"] or 0),
                "last_ts_s": row["last_ts_s"],
                "in_crash": int(row["in_crash"] or 0),
                "warmup_rank": None if int(row["warmup_rank"] or 9999) >= 9999 else int(row["warmup_rank"]),
                "watched": False,
            }
            for row in rows
        }
        watched = list(dict.fromkeys(crash + warmup))
        symbols = []
        for symbol in watched:
            item = by_symbol.pop(symbol, {
                "symbol": symbol, "n": 0,
                "appeared": 0, "pulled": 0, "eaten": 0, "flicker": 0,
                "iceberg": 0, "layering": 0, "bait_confirmed": 0, "bait_failed": 0,
                "last_ts_s": None, "in_crash": int(symbol in set(crash)),
                "warmup_rank": (warmup.index(symbol) + 1) if symbol in warmup else None,
            })
            item["watched"] = True
            if item.get("warmup_rank") is None and symbol in warmup:
                item["warmup_rank"] = warmup.index(symbol) + 1
            item["in_crash"] = int(item.get("in_crash") or 0) or int(symbol in set(crash))
            symbols.append(item)
        leftovers = sorted(by_symbol.values(), key=lambda x: -int(x.get("n") or 0))
        truncated = len(leftovers) > 20
        symbols.extend(leftovers[:20])
        return {
            **empty,
            "kinds": kinds,
            "symbols": symbols,
            "event_count": event_count,
            "truncated": truncated,
        }
    finally:
        conn.close()


def api_research_wall_ledger_events(qs: dict) -> dict:
    """单币墙事件；symbol 必填，避免扫全表。"""
    symbol = ((qs.get("symbol") or [""])[0] or "").strip()
    hours = _wall_hours(qs)
    since_ts_s = _wall_since_ts_s(qs, hours)
    try:
        requested = int((qs.get("limit") or [str(_WALL_EVENT_ROW_LIMIT)])[0])
    except (TypeError, ValueError):
        requested = _WALL_EVENT_ROW_LIMIT
    limit = min(max(requested, 1), _WALL_EVENT_ROW_LIMIT)
    empty = {
        "ok": False, "error": None, "note": _WALL_NOTE,
        "symbol": symbol or None, "hours": hours, "since_ts_s": since_ts_s,
        "items": [], "total": 0, "limit": limit, "truncated": False,
    }
    if not symbol:
        return {**empty, "error": "symbol 必填"}
    conn = _db()
    if conn is None:
        return {**empty, "error": "研究数据库尚未生成"}
    try:
        block_items, block_truncated = _wall_block_events(
            conn, since_ts_s, symbol=symbol, limit=limit + 1, newest=True,
        )
        if block_items:
            total = len(block_items)
            items = []
            for raw in block_items[-limit:]:
                item = dict(raw)
                item["details"] = _wall_safe_details(item.get("details"))
                items.append(item)
            return {
                **empty,
                "ok": True,
                "items": items,
                "total": total,
                "truncated": block_truncated or total > limit,
                "storage": "compressed_blocks",
            }
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='wall_events'"
        ).fetchone()
        if not exists:
            return {**empty, "ok": True, "note": empty["note"] + " 等待墙账本首次写入。"}
        total = int(conn.execute(
            "SELECT COUNT(*) FROM wall_events "
            "WHERE symbol=? AND ts_s>=? AND feature_version=?",
            (symbol, since_ts_s, WALL_FEATURE_VERSION),
        ).fetchone()[0])
        rows = conn.execute(
            "SELECT ts_s,symbol,side,price,event_kind,peak_notional,flicker_n,fate,"
            "bounce_high,opposite_follow,mid_price,pool_source,in_crash,warmup_rank,"
            "feature_version,config_hash,code_version,details_json "
            "FROM wall_events "
            "WHERE symbol=? AND ts_s>=? AND feature_version=? "
            "ORDER BY ts_s DESC, id DESC LIMIT ?",
            (symbol, since_ts_s, WALL_FEATURE_VERSION, limit),
        ).fetchall()
        items = []
        for row in reversed(list(rows)):
            item = dict(row)
            item["details"] = _wall_safe_details(item.pop("details_json", None))
            items.append(item)
        return {
            **empty,
            "ok": True,
            "items": items,
            "total": total,
            "truncated": total > limit,
        }
    finally:
        conn.close()


def _parse_wall_enabled(raw) -> bool:
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)) and raw in (0, 1):
        return bool(raw)
    if isinstance(raw, str):
        text = raw.strip().lower()
        if text in ("1", "true", "yes", "on", "开"):
            return True
        if text in ("0", "false", "no", "off", "关"):
            return False
    raise ValueError("enabled 必须是 true 或 false")


def api_research_wall_ledger_enabled(body: dict) -> dict:
    """写 RESEARCH_WALL_LEDGER_ENABLED。主进程热加载后停订盘口；不进开单门。"""
    enabled = _parse_wall_enabled((body or {}).get("enabled"))
    from core.config import _ENV_PATH, update_env_kv
    env_value = "true" if enabled else "false"
    if not update_env_kv(_ENV_PATH, "RESEARCH_WALL_LEDGER_ENABLED", env_value):
        return {"ok": False, "error": ".env 写入失败", "enabled": None}
    return {
        "ok": True,
        "enabled": enabled,
        "env_key": "RESEARCH_WALL_LEDGER_ENABLED",
        "note": (
            "已写入 .env。当前主进程若已吃到此热键，约 30 秒内停订盘口、不再写新事件；"
            "库里旧记录保留。不进开单门。"
        ),
    }


def _microstructure_coverage(
    conn: sqlite3.Connection, qs: dict, micro_columns: set[str]
) -> tuple[list[dict], bool]:
    """最近有限帧内比较实际池与影子池采集质量，不把它解释为收益。"""
    required = {"id", "pool_membership", "frame_reason", "input_valid", "recorded_ts_s"}
    if not required.issubset(micro_columns):
        return [], False

    optional = (
        "invalid_reason", "feature_version", "subscription_age_s",
        "last_event_age_ms", "max_gap_ms",
    )
    selected = [
        column if column in micro_columns else f"NULL AS {column}"
        for column in optional
    ]
    from_ts_s: float | None = None
    to_ts_s: float | None = None
    for query_key, op in (("from_ts_s", ">="), ("to_ts_s", "<=")):
        if not qs.get(query_key):
            continue
        try:
            value = float(qs[query_key][0])
        except (TypeError, ValueError):
            continue
        if op == ">=":
            from_ts_s = value
        else:
            to_ts_s = value
    # 先按主键截取最近窗口，再在内存应用时间范围；即使请求旧时间也不会扫完整张高频表。
    rows = conn.execute(
        "SELECT id,pool_membership,frame_reason,input_valid,recorded_ts_s,"
        + ",".join(selected)
        + " FROM microstructure_frames ORDER BY id DESC LIMIT ?",
        (_MICRO_COVERAGE_ROW_LIMIT,),
    ).fetchall()
    source_rows_truncated = conn.execute(
        "SELECT id FROM microstructure_frames ORDER BY id DESC LIMIT 1 OFFSET ?",
        (_MICRO_COVERAGE_ROW_LIMIT,),
    ).fetchone() is not None
    rows = [
        row for row in rows
        if (from_ts_s is None or float(row["recorded_ts_s"]) >= from_ts_s)
        and (to_ts_s is None or float(row["recorded_ts_s"]) <= to_ts_s)
    ]

    grouped: dict[str, list[sqlite3.Row]] = {}
    for row in rows:
        grouped.setdefault(row["pool_membership"] or "unknown", []).append(row)
    coverage = []
    for membership, group in sorted(grouped.items()):
        valid_count = sum(1 for row in group if int(row["input_valid"] or 0) == 1)
        periodic = [row for row in group if row["frame_reason"] == "periodic"]
        events = [row for row in group if row["frame_reason"] != "periodic"]
        periodic_valid_count = sum(
            1 for row in periodic if int(row["input_valid"] or 0) == 1
        )
        event_valid_count = sum(
            1 for row in events if int(row["input_valid"] or 0) == 1
        )
        invalid_reasons: dict[str, int] = {}
        feature_versions: dict[str, int] = {}
        for row in group:
            if int(row["input_valid"] or 0) != 1:
                reason = row["invalid_reason"] or "unknown"
                invalid_reasons[reason] = invalid_reasons.get(reason, 0) + 1
            version = row["feature_version"] or "legacy"
            feature_versions[version] = feature_versions.get(version, 0) + 1
        coverage.append({
            "pool_membership": membership,
            "frame_count": len(group),
            "periodic_count": len(periodic),
            "periodic_valid_count": periodic_valid_count,
            "periodic_valid_rate": (
                round(periodic_valid_count / len(periodic), 4) if periodic else None
            ),
            "event_count": len(events),
            "event_valid_count": event_valid_count,
            "event_valid_rate": (
                round(event_valid_count / len(events), 4) if events else None
            ),
            "valid_count": valid_count,
            "valid_rate": round(valid_count / len(group), 4) if group else None,
            "avg_subscription_age_s": _avg([row["subscription_age_s"] for row in group]),
            "avg_last_event_age_ms": _avg([row["last_event_age_ms"] for row in group]),
            "avg_max_gap_ms": _avg([row["max_gap_ms"] for row in group]),
            "invalid_reasons": invalid_reasons,
            "feature_versions": feature_versions,
        })
    return coverage, source_rows_truncated


def _microstructure_quantile_bands(samples: list[dict]) -> list[dict]:
    """按特征秩切三组；每组仍保留收益区间和路径风险，避免只看相关系数。"""
    if len(samples) < 6:
        return []
    ordered = sorted(samples, key=lambda item: item["feature_value"])
    buckets = [[], [], []]
    for index, item in enumerate(ordered):
        bucket_index = min(2, index * 3 // len(ordered))
        buckets[bucket_index].append(item)
    out = []
    for label, bucket in zip(("low", "middle", "high"), buckets):
        returns = [item["return_1h_ratio"] for item in bucket]
        mean_return, return_low, return_high = _mean_ci95(returns)
        positive_count = sum(1 for value in returns if value > 0)
        mfe_values = [item["mfe_ratio"] for item in bucket if item["mfe_ratio"] is not None]
        mae_values = [item["mae_ratio"] for item in bucket if item["mae_ratio"] is not None]
        touch_count = sum(1 for value in mfe_values if value >= _WIN_1H)
        positive_low, positive_high = _wilson_ci95(positive_count, len(returns))
        touch_low, touch_high = _wilson_ci95(touch_count, len(mfe_values))
        feature_values = [item["feature_value"] for item in bucket]
        out.append({
            "key": label,
            "count": len(bucket),
            "feature_min": round(min(feature_values), 6),
            "feature_max": round(max(feature_values), 6),
            "feature_avg": _avg(feature_values),
            "avg_return_1h_ratio": mean_return,
            "avg_return_1h_ci95_low": return_low,
            "avg_return_1h_ci95_high": return_high,
            "avg_mfe_ratio": _avg(mfe_values),
            "avg_mae_ratio": _avg(mae_values),
            "positive_1h_rate": round(positive_count / len(returns), 4),
            "positive_1h_rate_ci95_low": positive_low,
            "positive_1h_rate_ci95_high": positive_high,
            "touch_rate_1h": (
                round(touch_count / len(mfe_values), 4) if mfe_values else None
            ),
            "touch_rate_1h_ci95_low": touch_low,
            "touch_rate_1h_ci95_high": touch_high,
        })
    return out


def api_research_microstructure_analysis(qs: dict) -> dict:
    """决策时微观特征与候选前向结果的只读、有限扫描分析。"""
    empty = {
        "ok": True,
        "error": None,
        "overall": {
            "joined_frame_count": 0, "deduplicated_frame_count": 0,
            "valid_frame_count": 0, "invalid_frame_count": 0,
            "candidate_count": 0, "feature_versions": {},
            "source_row_limit": _MICRO_ANALYSIS_ROW_LIMIT,
            "source_rows_truncated": False,
        },
        "features": [],
        "coverage": [],
        "coverage_scope": {
            "row_limit": _MICRO_COVERAGE_ROW_LIMIT, "source_rows_truncated": False,
        },
        "note": (
            "收益分析只用完成1h标签的决策前/决策时阶段事件帧；排除周期帧，"
            "按候选×阶段去重，并按策略、配置、代码和微观特征版本分组。"
            "仅供研究，不参与V5或下单。"
        ),
    }
    conn = _db()
    if conn is None:
        return {**empty, "ok": False, "error": "研究数据库尚未生成"}
    table_exists = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='microstructure_frames'"
    ).fetchone()
    if not table_exists:
        conn.close()
        return {**empty, "note": "等待微观研究首次启动"}

    micro_columns = {
        row[1] for row in conn.execute("PRAGMA table_info(microstructure_frames)").fetchall()
    }
    coverage, coverage_truncated = _microstructure_coverage(conn, qs, micro_columns)
    empty["coverage"] = coverage
    empty["coverage_scope"]["source_rows_truncated"] = coverage_truncated
    candidate_columns = _candidate_columns(conn)
    required_candidate = {"candidate_id", "symbol", "done"}
    required_micro = {
        "id", "candidate_id", "frame_reason", "recorded_ts_s",
        "input_valid", "feature_version",
    }
    available_features = [name for name in _MICRO_FEATURES if name in micro_columns]
    if (not required_candidate.issubset(candidate_columns)
            or not required_micro.issubset(micro_columns)
            or not available_features):
        conn.close()
        return empty

    def candidate_value(column: str, alias_name: str) -> str:
        return f"c.{column} AS {alias_name}" if column in candidate_columns else f"NULL AS {alias_name}"

    candidate_time_column = next(
        (name for name in ("observed_ts_s", "created_ts_s", "created_ts")
         if name in candidate_columns),
        None,
    )
    if candidate_time_column is None:
        conn.close()
        return empty
    where, args = _candidate_scope(qs, candidate_columns, alias="c")
    where.extend([
        "c.done=1",
        "m.candidate_id IS NOT NULL",
        "m.candidate_id!=''",
        "m.frame_reason!='periodic'",
        "m.feature_version='microstructure_v2'",
        f"m.recorded_ts_s<=c.{candidate_time_column}+5",
    ])
    outcome_terms = []
    for column in ("forward_return_1h_ratio", "ret_1h"):
        if column in candidate_columns:
            outcome_terms.append(f"c.{column} IS NOT NULL")
    if not outcome_terms:
        conn.close()
        return empty
    where.append("(" + " OR ".join(outcome_terms) + ")")
    select_columns = [
        "m.id AS frame_id", "m.candidate_id", "m.frame_reason",
        "m.recorded_ts_s", "m.input_valid", "m.feature_version",
        "c.symbol", f"c.{candidate_time_column} AS candidate_ts_s",
        candidate_value(
            "strategy_id" if "strategy_id" in candidate_columns else "strategy",
            "candidate_strategy_id",
        ),
        candidate_value("config_hash", "candidate_config_hash"),
        candidate_value("config_hash_schema", "candidate_config_hash_schema"),
        candidate_value("code_version", "candidate_code_version"),
        candidate_value("forward_return_1h_ratio", "canonical_return_1h_ratio"),
        candidate_value("ret_1h", "legacy_return_1h_ratio"),
        candidate_value("max_favorable_excursion_ratio", "canonical_mfe_ratio"),
        candidate_value("mfe", "legacy_mfe_ratio"),
        candidate_value("max_adverse_excursion_ratio", "canonical_mae_ratio"),
        candidate_value("mae", "legacy_mae_ratio"),
        *(f"m.{feature}" for feature in available_features),
    ]
    source_rows_truncated = conn.execute(
        "SELECT id FROM microstructure_frames "
        "WHERE frame_reason!='periodic' "
        "AND feature_version='microstructure_v2' "
        "ORDER BY id DESC LIMIT 1 OFFSET ?",
        (_MICRO_ANALYSIS_ROW_LIMIT,),
    ).fetchone() is not None
    rows = conn.execute(
        "WITH recent_micro AS (SELECT * FROM microstructure_frames "
        "WHERE frame_reason!='periodic' "
        "AND feature_version='microstructure_v2' "
        "ORDER BY id DESC LIMIT ?) SELECT " + ",".join(select_columns)
        + " FROM recent_micro m JOIN candidates c "
        "ON c.candidate_id=m.candidate_id WHERE " + " AND ".join(where)
        + " ORDER BY m.id DESC",
        [_MICRO_ANALYSIS_ROW_LIMIT] + args,
    ).fetchall()
    conn.close()

    # SQL 已按新到旧排序；每个 episode 的同一阶段仅保留最后一帧。
    deduplicated: list[sqlite3.Row] = []
    seen: set[tuple[str, str]] = set()
    normalized_stage_by_frame: dict[int, str] = {}
    for row in rows:
        normalized_stage = _micro_analysis_stage(row["frame_reason"])
        key = (row["candidate_id"], normalized_stage)
        if key in seen:
            continue
        seen.add(key)
        deduplicated.append(row)
        normalized_stage_by_frame[int(row["frame_id"])] = normalized_stage

    def compatible_value(row: sqlite3.Row, canonical: str, legacy: str) -> float | None:
        canonical_value = row[canonical]
        legacy_value = row[legacy]
        value = (
            legacy_value
            if canonical_value is None or (canonical_value == 0 and legacy_value not in (None, 0))
            else canonical_value
        )
        if value is None:
            return None
        number = float(value)
        return number if math.isfinite(number) else None

    version_counts: dict[str, int] = {}
    for row in deduplicated:
        version = row["feature_version"] or "legacy"
        version_counts[version] = version_counts.get(version, 0) + 1
    valid_rows = [row for row in deduplicated if int(row["input_valid"] or 0) == 1]
    grouped: dict[tuple[str, str, str, str, str, str, str], list[dict]] = {}
    for row in valid_rows:
        return_1h = compatible_value(
            row, "canonical_return_1h_ratio", "legacy_return_1h_ratio"
        )
        if return_1h is None:
            continue
        mfe = compatible_value(row, "canonical_mfe_ratio", "legacy_mfe_ratio")
        mae = compatible_value(row, "canonical_mae_ratio", "legacy_mae_ratio")
        for feature in available_features:
            raw_value = row[feature]
            if raw_value is None:
                continue
            feature_value = float(raw_value)
            if not math.isfinite(feature_value):
                continue
            key = (
                normalize_strategy_id(row["candidate_strategy_id"]),
                row["candidate_config_hash"] or "legacy",
                (
                    row["candidate_config_hash_schema"]
                    or (
                        "legacy_full_cfg"
                        if row["candidate_config_hash"] else "unversioned"
                    )
                ),
                row["candidate_code_version"] or "legacy",
                row["feature_version"] or "legacy",
                normalized_stage_by_frame[int(row["frame_id"])], feature,
            )
            grouped.setdefault(key, []).append({
                "feature_value": feature_value,
                "return_1h_ratio": return_1h,
                "mfe_ratio": mfe,
                "mae_ratio": mae,
                "symbol": row["symbol"],
                "event_hour": int(float(row["candidate_ts_s"]) // 3600),
            })

    features = []
    for (
        strategy_id, config_hash_value, config_hash_schema, code_version, feature_version,
        frame_reason, feature,
    ), samples in grouped.items():
        feature_values = [item["feature_value"] for item in samples]
        symbol_count = len({item["symbol"] for item in samples})
        event_hour_count = len({item["event_hour"] for item in samples})
        inference_ready = (
            len(samples) >= 20 and symbol_count >= 5 and event_hour_count >= 5
        )
        features.append({
            "strategy_id": strategy_id,
            "config_hash": config_hash_value,
            "config_hash_schema": config_hash_schema,
            "code_version": code_version,
            "feature_version": feature_version,
            "frame_reason": frame_reason,
            "feature": feature,
            "count": len(samples),
            "symbol_count": symbol_count,
            "event_hour_count": event_hour_count,
            "avg": _avg(feature_values),
            "min": round(min(feature_values), 6),
            "max": round(max(feature_values), 6),
            "return_1h_corr": _pearson([
                (item["feature_value"], item["return_1h_ratio"]) for item in samples
            ]),
            "mfe_corr": _pearson([
                (item["feature_value"], item["mfe_ratio"])
                for item in samples if item["mfe_ratio"] is not None
            ]),
            "mae_corr": _pearson([
                (item["feature_value"], item["mae_ratio"])
                for item in samples if item["mae_ratio"] is not None
            ]),
            "inference_ready": inference_ready,
            "sample_insufficient": not inference_ready,
            "bands": _microstructure_quantile_bands(samples),
        })
    features.sort(key=lambda item: (
        not item["inference_ready"],
        -(abs(item["return_1h_corr"]) if item["return_1h_corr"] is not None else -1),
        -item["count"], item["strategy_id"], item["config_hash"],
        item["code_version"], item["frame_reason"], item["feature"],
    ))
    empty["overall"] = {
        "joined_frame_count": len(rows),
        "deduplicated_frame_count": len(deduplicated),
        "valid_frame_count": len(valid_rows),
        "invalid_frame_count": len(deduplicated) - len(valid_rows),
        "candidate_count": len({row["candidate_id"] for row in deduplicated}),
        "feature_versions": version_counts,
        "source_row_limit": _MICRO_ANALYSIS_ROW_LIMIT,
        "source_rows_truncated": source_rows_truncated,
    }
    empty["features"] = features
    return empty


def api_research_pool_snapshots(qs: dict) -> dict:
    """固定 35/15 与弹性影子池的集合变化，只读。"""
    conn = _db()
    if conn is None:
        return {"ok": False, "error": "研究数据库尚未生成", "items": []}
    limit = min(max(int((qs.get("limit") or ["100"])[0]), 1), 1000)
    try:
        rows = conn.execute(
            "SELECT * FROM pool_snapshots ORDER BY created_ts_s DESC,id DESC LIMIT ?",
            (limit,),
        ).fetchall()
    except sqlite3.OperationalError:
        conn.close()
        return {"ok": True, "error": None, "items": [], "note": "等待新版本写入首个池快照"}
    conn.close()
    items = []
    json_keys = (
        "actual_watchlist_json", "shadow_elastic_watchlist_json",
        "actual_warmup_json", "shadow_warmup_json", "crash_json",
        "forced_json", "effective_config_json",
    )
    for row in rows:
        item = dict(row)
        for key in json_keys:
            try:
                item[key.removesuffix("_json")] = json.loads(item.get(key) or "null")
            except Exception:
                item[key.removesuffix("_json")] = None
        items.append(item)
    return {"ok": True, "error": None, "items": items}


def api_research_warmup_episodes(qs: dict) -> dict:
    """预选 episode 事件账本 + 影子/实盘预热对照摘要（只读）。"""
    from core.shadow_dual_cfg import load_shadow_dual_config

    dual = load_shadow_dual_config()
    conn = _db()
    if conn is None:
        return {
            "ok": False, "error": "研究数据库尚未生成",
            "events": [], "compare": {}, "config": _shadow_dual_config_payload(dual),
        }
    limit = min(max(int((qs.get("limit") or ["200"])[0]), 1), 2000)
    symbol = (qs.get("symbol") or [""])[0].strip()
    kind = (qs.get("kind") or [""])[0].strip()
    validation_mode = (qs.get("validation_mode") or [""])[0].strip()
    config_hash = (qs.get("config_hash") or [""])[0].strip()
    code_version = (qs.get("code_version") or [""])[0].strip()
    from_ts_s = qs.get("from_ts_s")
    to_ts_s = qs.get("to_ts_s")

    clauses = ["1=1"]
    args: list = []
    if symbol:
        clauses.append("symbol=?")
        args.append(symbol)
    if kind:
        clauses.append("kind=?")
        args.append(kind)
    if validation_mode:
        clauses.append("validation_mode=?")
        args.append(validation_mode)
    if config_hash:
        clauses.append("config_hash=?")
        args.append(config_hash)
    if code_version:
        clauses.append("code_version=?")
        args.append(code_version)
    if from_ts_s:
        try:
            clauses.append("event_ts_s>=?")
            args.append(float(from_ts_s[0]))
        except (TypeError, ValueError):
            pass
    if to_ts_s:
        try:
            clauses.append("event_ts_s<=?")
            args.append(float(to_ts_s[0]))
        except (TypeError, ValueError):
            pass

    events: list[dict] = []
    try:
        rows = conn.execute(
            "SELECT * FROM warmup_episode_events WHERE "
            + " AND ".join(clauses)
            + " ORDER BY event_ts_s DESC, id DESC LIMIT ?",
            (*args, limit),
        ).fetchall()
        for row in rows:
            item = dict(row)
            try:
                item["metrics"] = json.loads(item.get("metrics_json") or "{}")
            except Exception:
                item["metrics"] = {}
            events.append(item)
    except sqlite3.OperationalError:
        conn.close()
        return {
            "ok": True, "error": None, "events": [],
            "compare": {
                "note": "等待新版本写入首个预选 episode 事件",
                "validation_mode_default": dual.default_validation_mode,
            },
            "config": _shadow_dual_config_payload(dual),
            "runtime_versions": _runtime_versions_payload(),
        }

    # 最近池快照对照
    actual_warmup: list[str] = []
    shadow_warmup: list[str] = []
    actual_watchlist: list[str] = []
    try:
        snap = conn.execute(
            "SELECT * FROM pool_snapshots ORDER BY created_ts_s DESC, id DESC LIMIT 1"
        ).fetchone()
        if snap:
            snap_d = dict(snap)
            for key, target in (
                ("actual_warmup_json", "actual_warmup"),
                ("shadow_warmup_json", "shadow_warmup"),
                ("actual_watchlist_json", "actual_watchlist"),
            ):
                try:
                    val = json.loads(snap_d.get(key) or "[]")
                except Exception:
                    val = []
                if target == "actual_warmup":
                    actual_warmup = list(val or [])
                elif target == "shadow_warmup":
                    shadow_warmup = list(val or [])
                else:
                    actual_watchlist = list(val or [])
    except sqlite3.OperationalError:
        pass
    conn.close()

    a_set, s_set = set(actual_warmup), set(shadow_warmup)
    overlap = [s for s in shadow_warmup if s in a_set]
    shadow_only = [s for s in shadow_warmup if s not in a_set]
    actual_only = [s for s in actual_warmup if s not in s_set]

    kind_counts: dict[str, int] = {}
    escalated_syms: set[str] = set()
    mode_counts: dict[str, int] = {}
    for ev in events:
        k = str(ev.get("kind") or "")
        kind_counts[k] = kind_counts.get(k, 0) + 1
        m = str(ev.get("validation_mode") or "")
        mode_counts[m] = mode_counts.get(m, 0) + 1
        if int(ev.get("warmup_escalated") or 0):
            escalated_syms.add(str(ev.get("symbol") or ""))

    # 活跃 episode：最近 OPEN/续砸且未 BREAK 的币（粗略：按最新事件）
    latest_by_sym: dict[str, dict] = {}
    for ev in events:
        sym = str(ev.get("symbol") or "")
        if not sym or sym in latest_by_sym:
            continue
        latest_by_sym[sym] = ev
    active = [
        {
            "symbol": sym,
            "kind": ev.get("kind"),
            "event_ts_s": ev.get("event_ts_s"),
            "warmup_escalated": bool(ev.get("warmup_escalated")),
            "cascade_level": ev.get("cascade_level"),
            "cont_hits": ev.get("cont_hits"),
            "peak_resets": ev.get("peak_resets"),
            "in_actual_watchlist": ev.get("in_actual_watchlist"),
            "in_shadow_warmup": ev.get("in_shadow_warmup"),
            "shadow_rank": ev.get("shadow_rank"),
            "validation_mode": ev.get("validation_mode"),
            "break_reason": ev.get("break_reason") or "",
        }
        for sym, ev in latest_by_sym.items()
        if str(ev.get("kind") or "") != "EPISODE_BREAK"
    ][:80]

    note = (
        f"validation_mode 默认 {dual.default_validation_mode}："
        "日常看板用 b（∩实盘池才可谈提前盯住）；"
        "影子独有币勿宣称有效；a(research-only) 稍后。"
    )
    return {
        "ok": True,
        "error": None,
        "events": events,
        "active_episodes": active,
        "compare": {
            "validation_mode_default": dual.default_validation_mode,
            "actual_warmup": actual_warmup,
            "shadow_warmup": shadow_warmup,
            "actual_watchlist": actual_watchlist,
            "overlap": overlap,
            "shadow_only": shadow_only,
            "actual_only": actual_only,
            "overlap_count": len(overlap),
            "shadow_only_count": len(shadow_only),
            "actual_only_count": len(actual_only),
            "escalated_symbols": sorted(escalated_syms),
            "escalated_count": len(escalated_syms),
            "event_counts_by_kind": kind_counts,
            "event_counts_by_mode": mode_counts,
            "note": note,
        },
        "config": _shadow_dual_config_payload(dual),
        "runtime_versions": _runtime_versions_payload(),
    }


def _crash_capture_source_label(source: str) -> str:
    if source == "warmup_promoted_to_crash":
        return "预热晋升"
    if source == "crash_pool":
        return "直捕"
    return source or "未知"


def _crash_capture_trigger_px(row: dict, context: dict) -> float | None:
    """进池瞬间价：候选 signal_price / signal_px，旧 context 再退回。"""
    blobs = (row, context if isinstance(context, dict) else {})
    keys = ("signal_price", "signal_px", "first_signal_px", "trigger_px")
    for blob in blobs:
        if not isinstance(blob, dict):
            continue
        for key in keys:
            raw = blob.get(key)
            if raw is None:
                continue
            try:
                px = float(raw)
            except (TypeError, ValueError):
                continue
            if px > 0:
                return px
    return None


def _crash_capture_drop(metrics: dict, context: dict, key: str, fallback=None):
    for blob, names in (
        (context, (key,)),
        (metrics, (key, f"{key.replace('drop_', '')}跌幅", "1m跌幅" if key == "drop_1m" else "3m跌幅")),
    ):
        if not isinstance(blob, dict):
            continue
        for name in names:
            raw = blob.get(name)
            if raw is None:
                continue
            try:
                return float(raw)
            except (TypeError, ValueError):
                continue
    return fallback


def api_research_crash_captures(qs: dict) -> dict:
    """急跌捕获账本：radar_admitted / crash_pool。默认锁现网 radar 哈希 + code_version。

    这是进急跌池的瞬间，不是当前坑里还有谁，也不是预热红柱 OPEN/CONT/BREAK。
    """
    rv = _runtime_versions_payload()
    limit = min(max(int((qs.get("limit") or ["24"])[0]), 1), 200)
    code_version = str((qs.get("code_version") or [""])[0] or "").strip()
    config_hash = str((qs.get("config_hash") or [""])[0] or "").strip()
    schema = str((qs.get("config_hash_schema") or [""])[0] or "").strip()
    if not code_version:
        code_version = str(rv.get("code_version") or "").strip()
    if not config_hash:
        config_hash = str((rv.get("by_strategy") or {}).get("radar") or "").strip()
    if not schema:
        schema = str(rv.get("schema") or "trading_cfg_v1").strip()

    cockpit, _err = _read_json(_COCKPIT_FILE)
    snap = (cockpit or {}).get("snapshot") or cockpit or {}
    crash_now = set()
    for item in snap.get("crash") or []:
        if isinstance(item, dict) and item.get("symbol"):
            crash_now.add(str(item["symbol"]))
        elif isinstance(item, str) and item:
            crash_now.add(item)
    from_ts_s = None
    if qs.get("from_ts_s"):
        try:
            from_ts_s = float(qs["from_ts_s"][0])
        except (TypeError, ValueError):
            from_ts_s = None

    note = ""
    lock = {
        "strategy": "radar",
        "config_hash_schema": schema or "trading_cfg_v1",
        "config_hash": config_hash,
        "code_version": code_version,
        "collection_started_ts_s": from_ts_s,
        "source": rv.get("source"),
        "authoritative": bool(rv.get("authoritative")),
    }
    empty = {
        "ok": True,
        "error": None,
        "items": [],
        "counts": {
            "n": 0, "unique_symbols": 0, "direct": 0, "promoted": 0,
        },
        "lock": lock,
        "note": note,
        "runtime_versions": rv,
    }
    if not code_version or not config_hash:
        empty["ok"] = False
        empty["error"] = "现网 radar 版本未锁定，不混样本"
        return empty

    conn = _db()
    if conn is None:
        empty["error"] = "研究数据库尚未生成"
        return empty

    clauses = [
        "f.stage='radar_admitted'",
        "f.reason='crash_pool'",
        "c.strategy_id='radar'",
        "c.config_hash=?",
        "c.code_version=?",
    ]
    args: list = [config_hash, code_version]
    if schema:
        clauses.append("(c.config_hash_schema=? OR c.config_hash_schema IS NULL OR c.config_hash_schema='')")
        args.append(schema)
    if from_ts_s:
        clauses.append("f.event_ts_s>=?")
        args.append(from_ts_s)

    items: list[dict] = []
    try:
        rows = conn.execute(
            """
            SELECT f.event_ts_s, f.symbol, f.discovery_source, f.candidate_id,
                   f.discovery_id, f.context_json,
                   c.crash_severity_score, c.drop_24h, c.left_leg_drawdown_ratio,
                   c.metrics_json, c.setup_type, c.signal_price, c.signal_px
            FROM funnel_events f
            JOIN candidates c ON c.candidate_id = f.candidate_id
            WHERE """ + " AND ".join(clauses) + """
            ORDER BY f.event_ts_s DESC, f.id DESC
            LIMIT ?
            """,
            (*args, limit),
        ).fetchall()
    except sqlite3.OperationalError:
        conn.close()
        empty["error"] = "急跌捕获表尚未就绪"
        return empty
    conn.close()

    symbols: set[str] = set()
    n_direct = n_promoted = 0
    for row in rows:
        d = dict(row)
        metrics = d.get("metrics_json")
        if isinstance(metrics, str) and metrics:
            try:
                metrics = json.loads(metrics)
            except Exception:
                metrics = {}
        if not isinstance(metrics, dict):
            metrics = {}
        context = d.get("context_json")
        if isinstance(context, str) and context:
            try:
                context = json.loads(context)
            except Exception:
                context = {}
        if not isinstance(context, dict):
            context = {}
        source = str(d.get("discovery_source") or "")
        if source == "crash_pool":
            n_direct += 1
        elif source == "warmup_promoted_to_crash":
            n_promoted += 1
        symbol = str(d.get("symbol") or "")
        if symbol:
            symbols.add(symbol)
        score = d.get("crash_severity_score")
        if score is None:
            score = context.get("score")
        try:
            score = float(score) if score is not None else None
        except (TypeError, ValueError):
            score = None
        drop_24h = d.get("drop_24h")
        try:
            drop_24h = float(drop_24h) if drop_24h is not None else None
        except (TypeError, ValueError):
            drop_24h = None
        items.append({
            "event_ts_s": d.get("event_ts_s"),
            "symbol": symbol,
            "discovery_source": source,
            "source_label": _crash_capture_source_label(source),
            "score": score,
            "trigger_px": _crash_capture_trigger_px(d, context),
            "drop_1m": _crash_capture_drop(metrics, context, "drop_1m"),
            "drop_3m": _crash_capture_drop(metrics, context, "drop_3m"),
            "drop_24h": drop_24h,
            "in_crash_now": symbol in crash_now,
            "candidate_id": d.get("candidate_id") or "",
            "discovery_id": d.get("discovery_id") or "",
        })

    return {
        "ok": True,
        "error": None,
        "items": items,
        "counts": {
            "n": len(items),
            "unique_symbols": len(symbols),
            "direct": n_direct,
            "promoted": n_promoted,
        },
        "lock": lock,
        "note": note,
        "runtime_versions": rv,
    }


def _shadow_dual_config_payload(dual) -> dict:
    return {
        "enabled": bool(dual.enabled),
        "open_vs_24h_red_peak": dual.open_vs_24h_red_peak,
        "cont_vs_peak": dual.cont_vs_peak,
        "bounce_break": dual.bounce_break,
        "refresh_sec": dual.refresh_sec,
        "max_symbols_per_refresh": dual.max_symbols_per_refresh,
        "db_soft_cap_gb": dual.db_soft_cap_gb,
        "db_warn_gb": dual.db_warn_gb,
        "default_validation_mode": dual.default_validation_mode,
        "a_min": dual.a_min,
        "b_min": dual.b_min,
        "trap_mult": dual.trap_mult,
        "abs_dual_enabled": dual.abs_dual_enabled,
        "micro_enrich_enabled": dual.micro_enrich_enabled,
    }


def api_research_v5_evaluation(qs: dict) -> dict:
    """只读的 V5 前向评估：按最终分数段比较收益路径，不反哺实时决策。"""
    conn = _db()
    if conn is None:
        return {"bands": [], "overall": {"count": 0}, "sample_insufficient": True}
    columns = _candidate_columns(conn)
    if "v5_evaluated" not in columns:
        conn.close()
        return {
            "bands": [], "overall": {"count": 0, "evaluable_1h": 0},
            "sample_insufficient": True,
            "note": "legacy 研究库无法证明是否真实执行过 V5，已从 V5 评估排除",
        }
    strategy_col = "strategy_id" if "strategy_id" in columns else "strategy"
    score_col = "final_v5_score" if "final_v5_score" in columns else "v4_total"
    base_col = "base_v4_score" if "base_v4_score" in columns else "NULL"
    ret5_col = "forward_return_5m_ratio" if "forward_return_5m_ratio" in columns else "ret_5m"
    ret1h_col = "forward_return_1h_ratio" if "forward_return_1h_ratio" in columns else "ret_1h"
    mfe_col = "max_favorable_excursion_ratio" if "max_favorable_excursion_ratio" in columns else "mfe"
    mae_col = "max_adverse_excursion_ratio" if "max_adverse_excursion_ratio" in columns else "mae"
    realized_col = "realized_pnl_usdt" if "realized_pnl_usdt" in columns else (
        "realized_pnl" if "realized_pnl" in columns else "NULL"
    )
    fee_col = "fee_usdt" if "fee_usdt" in columns else "NULL"
    slippage_col = "slippage_bps" if "slippage_bps" in columns else "NULL"
    realized_return_col = (
        "realized_return_ratio" if "realized_return_ratio" in columns else "NULL"
    )
    risk_json_col = "portfolio_risk_json" if "portfolio_risk_json" in columns else "NULL"
    scoped_qs = {key: list(value) for key, value in qs.items()}
    scoped_qs["strategy"] = ["r45"]
    where_parts, args = _candidate_scope(scoped_qs, columns)
    where_parts.append("v5_evaluated=1")
    where = " AND ".join(where_parts)
    rows = conn.execute(
        f"SELECT {score_col} final_score,{base_col} base_score,"
        f"{ret5_col} ret5,{ret1h_col} ret1h,{mfe_col} mfe,{mae_col} mae,"
        f"{realized_col} realized,{fee_col} fee,{slippage_col} slippage,"
        f"{realized_return_col} realized_return,{risk_json_col} risk_json FROM candidates "
        f"WHERE {where} AND {score_col} IS NOT NULL",
        args,
    ).fetchall()
    conn.close()

    def band(score: float) -> str:
        low = math.floor(float(score))
        return f"{low}-{low + 1}"

    grouped: dict[str, list] = {}
    for row in rows:
        grouped.setdefault(band(row["final_score"]), []).append(row)
    bands = []
    for key, group in sorted(grouped.items(), key=lambda item: float(item[0].split("-")[0])):
        eval_1h = [row for row in group if row["ret1h"] is not None]
        realized = [float(row["realized"]) for row in group if row["realized"] is not None]
        fees = [float(row["fee"]) for row in group if row["fee"] is not None]
        slippages = [float(row["slippage"]) for row in group if row["slippage"] is not None]
        realized_returns = [
            float(row["realized_return"]) for row in group
            if row["realized_return"] is not None
        ]
        realized_r_multiples: list[float] = []
        for row in group:
            if row["realized"] is None or not row["risk_json"]:
                continue
            try:
                risk_snapshot = json.loads(row["risk_json"])
                planned_worst_loss = float(risk_snapshot.get("planned_worst_loss_usdt") or 0)
                if planned_worst_loss > 0:
                    realized_r_multiples.append(float(row["realized"]) / planned_worst_loss)
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
        deltas = [
            float(row["final_score"]) - float(row["base_score"])
            for row in group if row["base_score"] is not None
        ]
        avg_return_1h, return_ci_low, return_ci_high = _mean_ci95([
            row["ret1h"] for row in eval_1h
        ])
        positive_count = sum(1 for row in eval_1h if float(row["ret1h"]) > 0)
        positive_ci_low, positive_ci_high = _wilson_ci95(positive_count, len(eval_1h))
        bands.append({
            "score_band": key,
            "count": len(group),
            "evaluable_1h": len(eval_1h),
            "avg_v5_delta": _avg(deltas),
            "avg_forward_return_5m_ratio": _avg([row["ret5"] for row in group]),
            "avg_forward_return_1h_ratio": avg_return_1h,
            "avg_forward_return_1h_ci95_low": return_ci_low,
            "avg_forward_return_1h_ci95_high": return_ci_high,
            "avg_mfe_ratio": _avg([row["mfe"] for row in eval_1h]),
            "avg_mae_ratio": _avg([row["mae"] for row in eval_1h]),
            "positive_1h_rate": (
                round(positive_count / len(eval_1h), 4)
                if eval_1h else None
            ),
            "positive_1h_rate_ci95_low": positive_ci_low,
            "positive_1h_rate_ci95_high": positive_ci_high,
            "realized_count": len(realized),
            "realized_pnl_usdt": round(sum(realized), 4) if realized else None,
            "avg_realized_pnl_usdt": _avg(realized),
            "avg_realized_return_ratio": _avg(realized_returns),
            "realized_r_multiple_count": len(realized_r_multiples),
            "avg_realized_r_multiple": _avg(realized_r_multiples),
            "recorded_fee_count": len(fees),
            "recorded_fee_usdt": round(sum(fees), 4) if fees else None,
            "avg_slippage_bps": _avg(slippages),
            "sample_insufficient": len(eval_1h) < 20,
        })
    evaluable = sum(1 for row in rows if row["ret1h"] is not None)
    return {
        "overall": {"count": len(rows), "evaluable_1h": evaluable},
        "bands": bands,
        "sample_insufficient": evaluable < 20,
        "note": "只读前向评估，不参与实时信号或仓位计算",
    }


def _manual_hold_totals(items: list[dict], whitelist_n: int) -> dict:
    pos_n = sum(1 for i in items if i.get("status") == "position")
    orders_n = sum(1 for i in items if i.get("status") == "orders_only")
    idle_n = sum(1 for i in items if i.get("status") == "idle")
    notional = sum(float(i.get("notional") or 0) for i in items)
    upnl = sum(float(i["pnl_usdt"]) for i in items if i.get("pnl_usdt") is not None)
    no_stop = sum(
        1 for i in items
        if i.get("status") == "position" and i.get("has_stop_order") is False
    )
    return {
        "whitelist": whitelist_n,
        "positions": pos_n,
        "orders_only": orders_n,
        "idle": idle_n,
        "notional": round(notional, 4),
        "pnl_usdt": round(upnl, 4),
        "no_stop": no_stop,
    }


def api_manual_hold(_qs: dict) -> dict:
    """白名单以当前 .env ∪ extra 为准；仓/挂单来自主进程 sidecar，dashboard 不连交易所。"""
    from core.config import Config
    from core.manual_hold_registry import load_extra_symbols, parse_manual_hold_symbols, whitelist_source
    from core.manual_hold_view import (
        R45_OPEN_SLOTS,
        build_manual_hold_item,
        recent_r45_opened_symbols,
        snapshot_path,
    )
    from core.manual_hold_pnl import load_manual_closes, manual_pnl_curve
    from core.manual_hold_cmd import action_catalog

    cfg = Config()
    env_symbols = parse_manual_hold_symbols(getattr(cfg, "manual_hold_symbols", "") or "")
    extra_symbols = load_extra_symbols()
    live_all = env_symbols | extra_symbols

    raw, file_err = _read_json(str(snapshot_path()))
    if not isinstance(raw, dict):
        raw = {}
    ts = float(raw.get("ts") or 0) if raw else 0.0
    age = time.time() - ts if ts else None
    stale_limit = 45.0
    stale = age is None or age > stale_limit

    items_by_sym: dict[str, dict] = {}
    for it in raw.get("items") or []:
        if isinstance(it, dict) and it.get("symbol"):
            items_by_sym[str(it["symbol"])] = it

    items: list[dict] = []
    for sym in sorted(live_all | set(items_by_sym)):
        row = items_by_sym.get(sym)
        if row is not None:
            merged = dict(row)
            merged["source"] = whitelist_source(sym, env_symbols, extra_symbols)
            merged["in_whitelist"] = sym in live_all
            items.append(merged)
        else:
            items.append(build_manual_hold_item(
                sym,
                env_symbols=env_symbols,
                extra_symbols=extra_symbols,
                position=None,
                conditional_orders=[],
                open_orders=[],
            ))

    note = raw.get("note")
    error = raw.get("error") or (None if raw else file_err)
    if not raw:
        note = note or "主进程尚未写手动持仓快照，重启后才会出现仓位和挂单"
        error = None

    return {
        "ok": True,
        "source": "manual_hold.json" if raw else "whitelist",
        "stale": bool(raw) and stale,
        "age_sec": round(age, 1) if age is not None else None,
        "dry_run": bool(raw.get("dry_run") if raw else cfg.dry_run),
        "error": error,
        "note": note,
        "env_symbols": sorted(env_symbols),
        "extra_symbols": sorted(extra_symbols),
        "r45_opened_symbols": recent_r45_opened_symbols(limit=R45_OPEN_SLOTS),
        "r45_open_slots": R45_OPEN_SLOTS,
        "pnl_curve": manual_pnl_curve(load_manual_closes(limit=80)),
        "whitelist": sorted(live_all),
        "items": items,
        "totals": _manual_hold_totals(items, len(live_all)),
        "bot_managed": False,
        "trail_enabled": bool(raw.get("trail_enabled", True)),
        "hint": (
            "网页是主操作台。加仓 / 全平 / 挂止损在本页确认后由主进程执行；Telegram 只是备用。"
            "币安 App/网页做多会自动进 extra，不必再手加。"
            "追踪要在持仓行点「开追踪」：从入场-6%起只上移。没有微峰止盈。"
        ),
        "actions": action_catalog(),
    }


def api_manual_hold_action_status(qs: dict) -> dict:
    from core.manual_hold_cmd import peek_command
    cmd_id = str((qs.get("id") or [""])[0] or "")
    got = peek_command(cmd_id)
    if not got:
        return {"ok": False, "status": "unknown", "id": cmd_id, "error": "还没有这条命令"}
    status = str(got.get("status") or "unknown")
    in_flight = status in ("queued", "running")
    ok = True if in_flight else bool(got.get("ok"))
    return {
        "ok": ok,
        "status": status,
        "id": cmd_id,
        "action": got.get("action"),
        "symbol": got.get("symbol"),
        "message": got.get("message"),
        "error": None if ok else (got.get("message") or got.get("error")),
    }


def api_manual_hold_action(body: dict) -> dict:
    """入队并等待主进程执行。dashboard 不连交易所、不下单。"""
    from core.config import Config
    from core.manual_hold_cmd import enqueue_command, wait_result
    from core.manual_hold_registry import load_extra_symbols, parse_manual_hold_symbols

    if not isinstance(body, dict):
        return {"ok": False, "error": "请求体必须是 JSON 对象"}
    cfg = Config()
    if getattr(cfg, "dry_run", False) or getattr(cfg, "paper_trading_enabled", False):
        return {"ok": False, "error": "模拟/纸交易模式拒绝实盘手动操作"}
    whitelist = parse_manual_hold_symbols(cfg.manual_hold_symbols) | load_extra_symbols()
    queued = enqueue_command(body, whitelist=whitelist)
    if not queued.get("ok"):
        return queued
    result = wait_result(str(queued["id"]), timeout_s=20.0)
    if result is None:
        from core.manual_hold_cmd import peek_command
        peeked = peek_command(str(queued["id"])) or {}
        status = peeked.get("status") or "queued"
        return {
            "ok": True,
            "status": status,
            "id": queued["id"],
            "action": queued.get("action"),
            "symbol": queued.get("symbol"),
            "message": (
                "已入队，主进程还没执行。"
                "网页真下单需要重启过带命令队列的主进程。"
                "看到结果前不要再点同一操作，否则会下两笔。"
            ),
            "error": None,
        }
    return {
        "ok": bool(result.get("ok")),
        "status": result.get("status") or "done",
        "id": queued["id"],
        "action": result.get("action"),
        "symbol": result.get("symbol"),
        "message": result.get("message"),
        "error": None if result.get("ok") else result.get("message"),
    }


def api_manual_hold_whitelist(body: dict) -> dict:
    """写入 extra 白名单，不改 .env，不连交易所。"""
    from core.config import Config
    from core.manual_hold_cmd import action_catalog
    from core.manual_hold_registry import (
        add_manual_hold_symbol,
        is_plausible_manual_symbol,
        load_extra_symbols,
        normalize_manual_symbol,
        parse_manual_hold_symbols,
    )

    if not isinstance(body, dict):
        return {"ok": False, "error": "请求体必须是 JSON 对象"}
    expect = str((action_catalog().get("confirm") or {}).get("whitelist_add") or "WHITELIST_ADD")
    if str(body.get("confirm") or "") != expect:
        return {"ok": False, "error": "确认口令不匹配"}
    raw = str(body.get("symbol") or "")
    symbol = normalize_manual_symbol(raw)
    if not symbol or not is_plausible_manual_symbol(raw):
        return {"ok": False, "error": "标的格式不对，填 BTC、ETH 这种"}
    base = symbol.replace("/USDT:USDT", "")
    cfg = Config()
    env_symbols = parse_manual_hold_symbols(getattr(cfg, "manual_hold_symbols", "") or "")
    extra_symbols = load_extra_symbols()
    if symbol in env_symbols:
        return {"ok": False, "error": f"{base} 已在 .env 常驻名单"}
    if symbol in extra_symbols:
        return {"ok": False, "error": f"{base} 已在 extra 名单"}
    try:
        added = add_manual_hold_symbol(symbol)
    except ValueError as e:
        return {"ok": False, "error": str(e)}
    if not added:
        return {"ok": False, "error": f"{base} 已在 extra 名单"}
    return {
        "ok": True,
        "symbol": symbol,
        "message": f"已加入 extra：{base}。不改 .env，R45 不会接管。",
        "extra_symbols": sorted(load_extra_symbols()),
    }


def api_positions(_qs: dict) -> dict:
    """优先 cockpit 实时快照；回退 positions.json，并显式报错。"""
    cockpit, c_err = _read_json(_COCKPIT_FILE)
    if cockpit and not c_err:
        ts = float(cockpit.get("ts") or 0)
        age = time.time() - ts if ts else None
        return {
            "ok": True,
            "source": "cockpit",
            "stale": age is None or age > _STALE_SEC,
            "age_sec": round(age, 1) if age is not None else None,
            "positions": cockpit.get("positions") or [],
            "risk": (cockpit.get("risk") or {}),
            "sl_coverage": cockpit.get("sl_coverage") or {},
            "error": None,
        }
    if not os.path.exists(_POS_FILE):
        return {
            "ok": False,
            "source": "none",
            "positions": [],
            "risk": {},
            "error": c_err or "positions.json 与 cockpit.json 均不可用",
            "stale": True,
        }
    try:
        with open(_POS_FILE) as f:
            raw = json.load(f)
    except Exception as e:
        return {"ok": False, "source": "positions.json", "positions": [], "risk": {},
                "error": str(e), "stale": True}
    pos = raw.get("positions", {})
    return {
        "ok": True,
        "source": "positions.json",
        "stale": True,
        "positions": list(pos.values()),
        "risk": raw.get("_r45_risk", {}),
        "error": None,
        "note": "cockpit 不可用，回退崩溃恢复文件（非实时）",
    }


def _merge_trades(rows: list[dict]) -> list[dict]:
    """把同一标的的开/加/平合成完整交易（按时间正序扫，平仓收束）。"""
    # 输入最新在上；先反转为时间正序
    chron = list(reversed(rows))
    open_stacks: dict[str, dict] = {}
    done: list[dict] = []
    for t in chron:
        sym = t.get("symbol") or ""
        action = t.get("action") or ""
        kind = "dry_run" if t.get("dry_run") else (
            "manual" if "manual" in str(t.get("reason", "")).lower()
            or str(t.get("entry_type", "")).lower() == "manual"
            else ("recovered" if "recover" in str(t.get("reason", "")).lower() else "strategy")
        )
        if action in ("open", "stack"):
            cur = open_stacks.get(sym)
            if cur is None or action == "open":
                open_stacks[sym] = {
                    "symbol": sym,
                    "kind": kind,
                    "opened_at": t.get("ts"),
                    "opened_str": t.get("ts_str"),
                    "entry_price": t.get("entry_price"),
                    "candidate_id": t.get("candidate_id") or "",
                    "adds": 0,
                    "v4_score": t.get("v4_score"),
                    "events": [t],
                }
            else:
                cur["adds"] += 1
                cur["events"].append(t)
                if t.get("entry_price"):
                    cur["entry_price"] = t.get("entry_price")
        elif action == "close":
            cur = open_stacks.pop(sym, None)
            done.append({
                "symbol": sym,
                "kind": kind if cur is None else cur.get("kind", kind),
                "opened_at": cur.get("opened_at") if cur else None,
                "closed_at": t.get("ts"),
                "opened_str": cur.get("opened_str") if cur else None,
                "closed_str": t.get("ts_str"),
                "entry_price": (cur or {}).get("entry_price") or t.get("entry_price"),
                "exit_price": t.get("exit_price"),
                "pnl_pct": t.get("pnl_pct"),
                "pnl_usdt": t.get("pnl_usdt"),
                "hold_seconds": t.get("hold_seconds"),
                "adds": (cur or {}).get("adds", 0),
                "v4_score": (cur or {}).get("v4_score") or t.get("v4_score"),
                "reason": t.get("reason"),
                "candidate_id": (cur or {}).get("candidate_id") or t.get("candidate_id") or "",
                "dry_run": bool(t.get("dry_run")),
            })
        else:
            done.append({"symbol": sym, "kind": kind, "raw": True, **t})
    # 未平仓的开仓也列出
    for sym, cur in open_stacks.items():
        done.append({
            "symbol": sym,
            "kind": cur.get("kind"),
            "opened_at": cur.get("opened_at"),
            "closed_at": None,
            "opened_str": cur.get("opened_str"),
            "closed_str": None,
            "entry_price": cur.get("entry_price"),
            "exit_price": None,
            "pnl_pct": None,
            "pnl_usdt": None,
            "hold_seconds": None,
            "adds": cur.get("adds", 0),
            "v4_score": cur.get("v4_score"),
            "reason": "持仓中",
            "open": True,
        })
    done.sort(key=lambda x: -(x.get("closed_at") or x.get("opened_at") or 0))
    return done


def api_trades(qs: dict) -> dict:
    if not os.path.exists(_TRADES_FILE):
        return {"ok": True, "trades": [], "merged": [], "stats": {}}
    limit = min(int((qs.get("limit") or ["300"])[0]), 2000)
    try:
        rows = _read_trade_tail(limit)
    except Exception as e:
        return {"ok": False, "trades": [], "merged": [], "error": str(e)}
    recent = [_canonical_trade(item) for item in rows]
    merged = _merge_trades(recent)
    by_kind: dict[str, list] = {}
    for m in merged:
        if m.get("pnl_usdt") is None:
            continue
        by_kind.setdefault(m.get("kind") or "strategy", []).append(m)
    stats = {}
    for k, items in by_kind.items():
        wins = sum(1 for i in items if (i.get("pnl_usdt") or 0) > 0)
        stats[k] = {
            "count": len(items),
            "wins": wins,
            "win_rate": round(wins / len(items), 4) if items else None,
            "realized": round(sum(i.get("pnl_usdt") or 0 for i in items), 4),
        }
    return {"ok": True, "trades": recent, "merged": merged, "stats": stats, "error": None}


api_research = api_shadow
api_research_summary = api_shadow_summary
api_research_components = api_shadow_components


def api_auth_bootstrap(_qs: dict) -> dict:
    """仅本机可读：给前端一次拿 token。可变 POST 仍须带 Bearer。"""
    return {
        "ok": True,
        "token": _dashboard_token(),
        "header": "Authorization",
        "scheme": "Bearer",
        "note": "口令勿外传；可变接口必须带此 token",
    }


def api_trader_research(_qs):
    return TraderResearchStore(_DATA_DIR).overview()


def api_trader_activity(_qs):
    return TraderResearchStore(_DATA_DIR).observation_activity()


def api_trader_radar(qs):
    return TraderResearchStore(_DATA_DIR).radar(include_events=(qs.get("market_only") or [""])[0] != "1")


def api_trader_window(qs):
    now = time.time()
    start = float((qs.get("start") or ["0"])[0])
    end = float((qs.get("end") or ["0"])[0])
    step = int((qs.get("step") or ["60"])[0])
    scope = (qs.get("scope") or ["all"])[0]
    offset = int((qs.get("offset") or ["0"])[0])
    if not (0 < start < end <= now + 120 and end - start <= 86_400
            and step in (60, 300, 3600, 14_400) and scope in ("all", "watch", "whale", "smart")
            and 0 <= offset <= 100_000):
        raise ValueError("观察时间窗或筛选无效")
    return TraderResearchStore(_DATA_DIR).observation_window(
        start, end, step, scope=scope, btc_only=(qs.get("btc") or [""])[0] == "1", offset=offset,
    )


def api_trader_replay(qs):
    identifier = (qs.get("id") or [""])[0]
    parts = identifier.split(":", 2)
    if len(parts) != 3 or len(identifier) > 384:
        raise ValueError("回看记录标识无效")
    return TraderResearchStore(_DATA_DIR).observation_replay(":".join(parts[:2]), parts[2])


def api_trader_watchlist(body):
    return TraderResearchStore(_DATA_DIR).update_watch(body)


_ROUTES = {
    "/api/cockpit": api_cockpit,
    "/api/radar": api_radar,
    "/api/research/traders": api_trader_research,
    "/api/research/trader-activity": api_trader_activity,
    "/api/research/trader-radar": api_trader_radar,
    "/api/research/trader-window": api_trader_window,
    "/api/research/trader-replay": api_trader_replay,
    "/api/risk": api_risk,
    "/api/research/breadth-series": api_breadth_series,
    "/api/research": api_research,
    "/api/research/summary": api_research_summary,
    "/api/research/components": api_research_components,
    "/api/research/diagnostics": api_research_diagnostics,
    "/api/research/lifecycle": api_research_lifecycle,
    "/api/research/microstructure": api_research_microstructure,
    "/api/research/microstructure/analysis": api_research_microstructure_analysis,
    "/api/research/microstructure/health": api_research_microstructure_health,
    "/api/research/wall-ledger": api_research_wall_ledger,
    "/api/research/wall-ledger/events": api_research_wall_ledger_events,
    "/api/research/pool-snapshots": api_research_pool_snapshots,
    "/api/research/warmup-episodes": api_research_warmup_episodes,
    "/api/research/crash-captures": api_research_crash_captures,
    "/api/research/v5-evaluation": api_research_v5_evaluation,
    "/api/research/runtime-versions": lambda _qs: _runtime_versions_payload(),
    "/api/shadow": api_shadow,
    "/api/shadow/summary": api_shadow_summary,
    "/api/shadow/components": api_shadow_components,
    "/api/positions": api_positions,
    "/api/manual-hold": api_manual_hold,
    "/api/manual-hold/action": api_manual_hold_action_status,
    "/api/trades": api_trades,
    "/api/auth/bootstrap": api_auth_bootstrap,
}

_POST_ROUTES = {
    "/api/research/trader-watchlist": api_trader_watchlist,
    "/api/manual-hold/action": api_manual_hold_action,
    "/api/manual-hold/whitelist": api_manual_hold_whitelist,
    "/api/research/wall-ledger/enabled": api_research_wall_ledger_enabled,
}

_MUTATING_POST = frozenset({
    "/api/research/trader-watchlist",
    "/api/manual-hold/action",
    "/api/manual-hold/whitelist",
    "/api/research/wall-ledger/enabled",
})

# Hyperliquid 观察是另一个进程，只读。公开页走 8787，不把那边的 /api/report 和洋葱的 /api 叠在一起。
_HL_ORIGIN = "http://127.0.0.1:8790"


def _hl_fetch(path: str) -> tuple[int, str, bytes]:
    req = urllib.request.Request(_HL_ORIGIN + path)
    try:
        with urllib.request.urlopen(req, timeout=8) as resp:
            ctype = resp.headers.get("Content-Type") or "application/octet-stream"
            return resp.status, ctype, resp.read()
    except Exception as exc:
        body = json.dumps(
            {"ready": False, "error": f"Hyperliquid 观察没在跑：{exc}"},
            ensure_ascii=False,
        ).encode("utf-8")
        return 502, "application/json; charset=utf-8", body


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_a):
        pass

    def _send_json(self, obj, code=200):
        body = json.dumps(obj, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path):
        ext = os.path.splitext(path)[1].lower()
        ctype = {
            ".html": "text/html; charset=utf-8", ".js": "text/javascript",
            ".css": "text/css", ".json": "application/json", ".svg": "image/svg+xml",
            ".ico": "image/x-icon", ".png": "image/png", ".woff2": "font/woff2",
        }.get(ext, "application/octet-stream")
        with open(path, "rb") as f:
            body = f.read()
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_raw(self, code, ctype, body):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _proxy_hyperliquid(self, route):
        if route == "/api/hl/report":
            code, ctype, body = _hl_fetch("/api/report")
            if code != 200:
                code = 200
            self._send_raw(code, "application/json; charset=utf-8", body)
            return
        code, ctype, body = _hl_fetch("/")
        if code == 200 and b"/api/report" in body:
            body = body.replace(b'fetch("/api/report")', b'fetch("/api/hl/report")')
            ctype = "text/html; charset=utf-8"
        elif code != 200:
            body = "<p>Hyperliquid 观察没在跑。</p>".encode("utf-8")
            ctype = "text/html; charset=utf-8"
            code = 200
        self._send_raw(code, ctype, body)

    def do_GET(self):
        parsed = urlparse(self.path)
        route = parsed.path
        if route in ("/api/hl/report", "/hl-view"):
            self._proxy_hyperliquid(route)
            return
        if route == "/api/auth/bootstrap":
            if not _host_is_local(self.headers):
                self._send_json({"ok": False, "error": "仅允许本机 Host 读取 token"}, 403)
                return
        if route in _ROUTES:
            try:
                self._send_json(_ROUTES[route](parse_qs(parsed.query)))
            except ValueError as e:
                self._send_json({"ok": False, "error": str(e)}, 400)
            except Exception as e:
                self._send_json({"ok": False, "error": str(e)}, 500)
            return
        if route.startswith("/api/"):
            self._send_json({
                "ok": False,
                "error": "API not found",
                "path": route,
                "hint": "dashboard 可能尚未重启到当前代码版本",
            }, 404)
            return
        if os.path.isdir(_WEB_DIST):
            rel = route.lstrip("/") or "index.html"
            fpath = os.path.normpath(os.path.join(_WEB_DIST, rel))
            if fpath.startswith(_WEB_DIST) and os.path.isfile(fpath):
                self._send_file(fpath)
                return
            index = os.path.join(_WEB_DIST, "index.html")
            if os.path.isfile(index):
                self._send_file(index)
                return
        self._send_json({"error": "not found", "path": route,
                         "hint": "前端未构建：cd web && npm i && npm run build"}, 404)

    def do_POST(self):
        parsed = urlparse(self.path)
        handler = _POST_ROUTES.get(parsed.path)
        if handler is None:
            self._send_json({"ok": False, "error": "not found"}, 404)
            return
        if parsed.path in _MUTATING_POST:
            ok, err = _authorize_mutator(self.headers)
            if not ok:
                self._send_json({"ok": False, "error": err}, 401)
                return
        try:
            content_length = int(self.headers.get("Content-Length") or 0)
            if content_length <= 0 or content_length > 65_536:
                self._send_json(
                    {"ok": False, "error": "JSON 请求体大小必须在 1-65536 bytes"},
                    400,
                )
                return
            body = json.loads(self.rfile.read(content_length).decode("utf-8"))
            self._send_json(handler(body))
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError, KeyError) as exc:
            self._send_json({"ok": False, "error": str(exc)}, 400)
        except Exception as exc:
            self._send_json({"ok": False, "error": str(exc)}, 500)


def _serve(host: str, port: int) -> ThreadingHTTPServer:
    srv = ThreadingHTTPServer((host, port), Handler)
    srv.allow_reuse_address = True
    print(f"洋葱观测台: http://{host}:{port}  (可变接口需 Bearer; cockpit={_COCKPIT_FILE})")
    return srv


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8787)
    ap.add_argument("--also", action="append", default=[], help="额外监听，形如 0.0.0.0:8788")
    ap.add_argument("--no-trader-research-worker", action="store_true")
    args = ap.parse_args()
    token = _dashboard_token()
    binds = [(args.host, args.port)]
    for item in args.also:
        host, _, port_s = item.rpartition(":")
        binds.append((host or "0.0.0.0", int(port_s)))
    servers = [_serve(host, port) for host, port in binds]
    if not args.no_trader_research_worker:
        threading.Thread(target=run_trader_research, args=(_DATA_DIR,), kwargs={"watch": True},
                         daemon=True, name="trader-research").start()
    print(f"可变接口鉴权: Bearer token 已就绪（env DASHBOARD_API_TOKEN 或 {_TOKEN_FILE}，len={len(token)}）")
    for srv in servers[1:]:
        threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        servers[0].serve_forever()
    except KeyboardInterrupt:
        for srv in servers:
            srv.shutdown()


if __name__ == "__main__":
    main()
