"""纸仓开仓后的价格路径跟踪（只记账，不参与开平仓）。

为什么不直接用 shadow.db 那套打标：那套的起点是 `signal_px`（信号发射瞬间成交价），
纸仓的起点是 `entry_price`（确认走完之后的成交价），中间差一个确认延迟，价格已经不同。
拿发射价当纸仓起点会让 MFE 系统性偏乐观。

为什么要独立于持仓：出场规则（trailing / hard_stop / micro_peak_tp）会截断路径，
而这里要的是「与出场解耦的入场质量标签」，所以纸仓平掉之后仍继续跟满窗口。
"""
from __future__ import annotations

import json
import logging
import os
import time
from typing import Any, Optional

log = logging.getLogger("paper_shadow_path")

PATH_SCHEMA = "paper_path_v1"
# 与 core/shadow.py 的 _HORIZONS 对齐，便于两套口径交叉验证
PATH_HORIZONS: tuple[tuple[int, str], ...] = (
    (10, "10s"), (30, "30s"), (60, "1m"), (300, "5m"),
    (900, "15m"), (1800, "30m"), (3600, "1h"),
)
PATH_MAX_HORIZON_S = max(secs for secs, _ in PATH_HORIZONS)
# 首达方向阈值，与 shadow.py 的 _PATH_THRESHOLD_RATIO 一致
PATH_THRESHOLD_RATIO = 0.01
PATH_SPARSE_INTERVAL_S = 15.0
PATH_SPARSE_MAX_POINTS = 20_000

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_PATH_FILE = os.path.join(_PROJECT_ROOT, "data", "paper_shadow_paths.json")


def horizon_lateness_tol(secs: int) -> float:
    """按 horizon 定迟到容忍：短档要准，长档放宽。迟到超容忍宁可留空也不补假值。"""
    return min(30.0, max(3.0, secs * 0.5))


def new_path_track(
    *,
    symbol: str,
    candidate_id: str,
    entry_price: float,
    opened_at: float,
    track_until_exit: bool = False,
) -> dict[str, Any]:
    """开仓瞬间建轨。mfe/mae 起点固定 0.0（entry 处 age=0、ret=0）。"""
    return {
        "schema": PATH_SCHEMA,
        "symbol": str(symbol or ""),
        "candidate_id": str(candidate_id or ""),
        "entry_price": float(entry_price or 0.0),
        "opened_at": float(opened_at or 0.0),
        "returns": {},
        "late": [],
        "mfe": 0.0,
        "mae": 0.0,
        "t_mfe": 0.0,
        "t_mae": 0.0,
        "first_extreme": "",
        "last_mark": float(entry_price or 0.0),
        "sample_count": 0,
        "last_sample_ts_s": None,
        "max_sample_gap_s": 0.0,
        "restart_count": 0,
        "track_until_exit": bool(track_until_exit),
        "horizons_complete": False,
        "sparse_sample_interval_s": PATH_SPARSE_INTERVAL_S,
        "sparse_samples": [],
        "last_sparse_sample_ts_s": None,
        "done": False,
    }


def _append_sparse_sample(track: dict, *, age: float, ret: float, now: float) -> None:
    if not bool(track.get("track_until_exit")):
        return
    interval = max(
        1.0, float(track.get("sparse_sample_interval_s") or PATH_SPARSE_INTERVAL_S)
    )
    last = _f(track.get("last_sparse_sample_ts_s"))
    if last is not None and float(now) - last < interval:
        return
    samples = track.setdefault("sparse_samples", [])
    if not isinstance(samples, list):
        samples = []
        track["sparse_samples"] = samples
    if len(samples) >= PATH_SPARSE_MAX_POINTS:
        # 保留全时段覆盖，牺牲一半时间分辨率；避免长持仓把运行记忆无限撑大。
        samples[:] = samples[::2]
        interval *= 2.0
        track["sparse_sample_interval_s"] = interval
    samples.append([round(float(age), 3), round(float(ret), 8)])
    track["last_sparse_sample_ts_s"] = float(now)


def update_path_track(
    track: dict,
    *,
    mark: float,
    now: float,
) -> dict:
    """喂一个价格采样点。纯函数式更新，调用方决定何时落盘。

    只用当前采样点之前的信息，不回填、不外推。
    """
    if not isinstance(track, dict) or (
        track.get("done") and not bool(track.get("track_until_exit"))
    ):
        return track if isinstance(track, dict) else {}
    entry = float(track.get("entry_price") or 0.0)
    px = float(mark or 0.0)
    if entry <= 0 or px <= 0:
        return track
    age = max(0.0, float(now) - float(track.get("opened_at") or 0.0))
    ret = px / entry - 1.0
    track["last_mark"] = px
    track["sample_count"] = int(track.get("sample_count") or 0) + 1
    previous_sample = _f(track.get("last_sample_ts_s"))
    if previous_sample is not None:
        track["max_sample_gap_s"] = max(
            float(track.get("max_sample_gap_s") or 0.0),
            max(0.0, float(now) - previous_sample),
        )
    track["last_sample_ts_s"] = float(now)
    _append_sparse_sample(track, age=age, ret=ret, now=now)

    if ret > float(track.get("mfe") or 0.0):
        track["mfe"] = ret
        track["t_mfe"] = age
    if ret < float(track.get("mae") or 0.0):
        track["mae"] = ret
        track["t_mae"] = age
    if not track.get("first_extreme"):
        if ret >= PATH_THRESHOLD_RATIO:
            track["first_extreme"] = "up"
        elif ret <= -PATH_THRESHOLD_RATIO:
            track["first_extreme"] = "down"

    returns = track.setdefault("returns", {})
    late = track.setdefault("late", [])
    for secs, name in PATH_HORIZONS:
        if name in returns or name in late:
            continue
        if age < secs:
            continue
        if age <= secs + horizon_lateness_tol(secs):
            returns[name] = ret
        else:
            # 采样断档（重启/断线）时不补假值，只标记该档作废
            late.append(name)

    horizons_complete = bool(
        age >= PATH_MAX_HORIZON_S + horizon_lateness_tol(PATH_MAX_HORIZON_S)
        or len(returns) + len(late) >= len(PATH_HORIZONS)
    )
    if horizons_complete:
        track["horizons_complete"] = True
        if not bool(track.get("track_until_exit")):
            track["done"] = True
    return track


def path_track_to_snapshot(track: dict) -> dict[str, Any]:
    """摊平成快照字段，供纸仓 v4 事件 / 实验室落库。"""
    if not isinstance(track, dict):
        return {}
    out: dict[str, Any] = {
        "path_schema": PATH_SCHEMA,
        "path_entry_price": _f(track.get("entry_price")),
        "path_mfe": _f(track.get("mfe")),
        "path_mae": _f(track.get("mae")),
        "path_t_mfe_s": _f(track.get("t_mfe")),
        "path_t_mae_s": _f(track.get("t_mae")),
        "path_first_extreme": str(track.get("first_extreme") or ""),
        "path_threshold_ratio": PATH_THRESHOLD_RATIO,
        "path_sample_count": _f(track.get("sample_count")),
        "path_max_sample_gap_s": _f(track.get("max_sample_gap_s")),
        "path_restart_count": int(track.get("restart_count") or 0),
        "path_track_until_exit": int(bool(track.get("track_until_exit"))),
        "path_horizons_complete": int(bool(track.get("horizons_complete"))),
        "path_sparse_sample_interval_s": _f(track.get("sparse_sample_interval_s")),
        "path_sparse_samples": list(track.get("sparse_samples") or []),
        "path_opened_ts_s": _f(track.get("opened_at")),
        "path_closed_ts_s": _f(track.get("closed_at")),
        "path_exit_reason": str(track.get("exit_reason") or ""),
        "path_reconstructed_at_exit": int(bool(track.get("path_reconstructed_at_exit"))),
        "path_done": int(bool(track.get("done"))),
    }
    returns = track.get("returns") if isinstance(track.get("returns"), dict) else {}
    late = track.get("late") if isinstance(track.get("late"), list) else []
    for _secs, name in PATH_HORIZONS:
        out[f"path_ret_{name}"] = _f(returns.get(name))
    out["path_late_horizons"] = list(late)
    out["path_quality_status"] = (
        "partial" if track.get("path_reconstructed_at_exit")
        else "ok" if track.get("done") and not late
        else "partial" if track.get("sample_count") else "missing"
    )
    return out


def _f(v: Any) -> Optional[float]:
    try:
        if v is None:
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def save_paths(paths: dict, *, path: str | None = None) -> bool:
    """落盘活跃轨道，重启后可续跟。失败忽略，不影响开平仓。"""
    target = path or _PATH_FILE
    try:
        os.makedirs(os.path.dirname(target), exist_ok=True)
        rows = [t for t in (paths or {}).values() if isinstance(t, dict)]
        tmp = target + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(rows, f, ensure_ascii=False)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, target)
        return True
    except Exception as exc:
        log.debug("纸仓路径落盘失败(忽略): %s", exc)
        return False


def load_paths(*, path: str | None = None, retain_unsubmitted: bool = False) -> dict[str, dict]:
    """默认恢复活跃轨道；入场决策可保留待提交记录，不重采历史。"""
    target = path or _PATH_FILE
    try:
        with open(target, "r", encoding="utf-8") as f:
            rows = json.load(f)
    except FileNotFoundError:
        return {}
    except Exception as exc:
        log.debug("纸仓路径恢复失败(忽略): %s", exc)
        return {}
    now = time.time()
    out: dict[str, dict] = {}
    for row in rows if isinstance(rows, list) else []:
        if not isinstance(row, dict):
            continue
        cid = str(row.get("candidate_id") or "")
        full_hold = bool(row.get("track_until_exit"))
        if not cid or (row.get("done") and not full_hold and not retain_unsubmitted):
            continue
        opened = _f(row.get("opened_at")) or 0.0
        if not retain_unsubmitted and not full_hold and now - opened > PATH_MAX_HORIZON_S + 60:
            continue
        row["restart_count"] = int(row.get("restart_count") or 0) + 1
        row["restored_ts_s"] = now
        out[cid] = row
    return out
