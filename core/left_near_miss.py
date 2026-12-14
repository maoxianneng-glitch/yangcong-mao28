"""左脚「差一点」影子档 + 入场质量门拦单跟踪。只记账，不碰真状态机、不进队列、不下单。

真左脚因放量 / 跌深 / 认砸没过、但落在差一点区间时，另起一条影子：
按真右脚、确认的形态条件走，走到确认就记一笔影子信号，再跟 1 小时价格。
同币真左脚成立时影子让位（superseded_by_live），避免与真信号双计。

入场质量门拒掉的真信号没有决策轨迹（signal 轨迹只在入队后建），这里一并跟 1 小时，
供上线后核对这道门拦得对不对。轨迹口径与 live_decision_path_v1 相同（update_path_track）。
"""
from __future__ import annotations

import json
import logging
import os
import time
from typing import Callable, Optional

from core.anchor_sim import AnchorEpisodeState, AnchorSimConfig, handle_anchor_break

log = logging.getLogger("left_near_miss")

SCHEMA = "left_near_miss_v1"
LIQ_PRE_LEFT = "liquidation_imbalance"
LEFT_TIMEOUT_S = 1800.0
CONFIRM_TIMEOUT_S = 3600.0
CONFIRM_MIN_ELAPSED_S = 5.0
PERSIST_INTERVAL_S = 60.0

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RECORD_FILE = os.path.join(_PROJECT_ROOT, "data", "left_near_miss.jsonl")
PATHS_FILE = os.path.join(_PROJECT_ROOT, "data", "left_near_miss_paths.json")


def classify_near_miss(
    *,
    vol_ratio: Optional[float],
    depth: Optional[float],
    pre_left: Optional[str],
    live_vol_min: float,
    live_depth_min: float,
    near_vol_min: float,
    near_depth_min: float,
    require_pre_left: bool = True,
) -> list[str]:
    """返回没过的真左脚门；不在差一点区间或三门全过时返回空列表。"""
    if vol_ratio is None or depth is None:
        return []
    if vol_ratio < near_vol_min or depth < near_depth_min:
        return []
    misses: list[str] = []
    if vol_ratio < live_vol_min:
        misses.append("volume")
    if depth < live_depth_min:
        misses.append("depth")
    if require_pre_left and pre_left is not None and pre_left != LIQ_PRE_LEFT:
        misses.append("pre_left")
    return misses


class ShadowParams:
    __slots__ = ("min_bounce", "bounce_speed_min", "retrace_min", "retrace_max",
                 "right_raise_min", "anchor")

    def __init__(self, *, min_bounce: float, bounce_speed_min: float, retrace_min: float,
                 retrace_max: float, right_raise_min: float, anchor: AnchorSimConfig):
        self.min_bounce = float(min_bounce)
        self.bounce_speed_min = float(bounce_speed_min)
        self.retrace_min = float(retrace_min)
        self.retrace_max = float(retrace_max)
        self.right_raise_min = float(right_raise_min)
        self.anchor = anchor


class NearMissEpisode:
    """影子左脚→右脚→确认。逐笔推进，时间一律用交易所成交时间。"""

    def __init__(self, *, symbol: str, episode_id: str, price: float, ts: float,
                 info: dict):
        self.symbol = symbol
        self.episode_id = episode_id
        self.left_price = float(price)
        self.left_ts = float(ts)
        self.anchor = AnchorEpisodeState(
            anchor_price=float(price), anchor0=float(price),
            episode_low=float(price), episode_low_ts=float(ts),
        )
        self.peak = float(price)
        self.stage = "left"
        self.right_ts: Optional[float] = None
        self.info = dict(info)

    def step(
        self,
        price: float,
        ts: float,
        params: ShadowParams,
        *,
        strict_active: bool = False,
        reclaim_3s: Optional[Callable[[], Optional[float]]] = None,
    ) -> str:
        """返回 continue / signal / end:<原因>。"""
        if price <= 0:
            return "continue"
        elapsed = ts - self.left_ts
        if self.stage == "left":
            if elapsed > LEFT_TIMEOUT_S:
                return "end:right_foot:timeout"
            if price > self.peak:
                self.peak = price
            broke = self._anchor_break(price, ts, params, "right_foot", strict_active, reclaim_3s)
            if broke is not None:
                return broke
            anchor = self.anchor.anchor_price
            bounce = (self.peak - anchor) / anchor
            if bounce < params.min_bounce:
                return "continue"
            if params.bounce_speed_min > 0 and elapsed > 0:
                if bounce / elapsed * 60.0 < params.bounce_speed_min:
                    return "continue"
            retrace = (price - anchor) / anchor
            if params.retrace_min <= retrace <= params.retrace_max:
                self.stage = "right"
                self.right_ts = ts
                self.info["bounce_ratio"] = bounce
            return "continue"
        if self.stage == "right":
            if elapsed > CONFIRM_TIMEOUT_S:
                return "end:confirmed:timeout"
            broke = self._anchor_break(price, ts, params, "confirmed", strict_active, reclaim_3s)
            if broke is not None:
                return broke
            anchor = self.anchor.anchor_price
            if params.right_raise_min > 0 and price < anchor * (1 + params.right_raise_min):
                return "continue"
            if elapsed < CONFIRM_MIN_ELAPSED_S:
                return "continue"
            return "signal"
        return "continue"

    def _anchor_break(self, price, ts, params, stage, strict_active, reclaim_3s) -> Optional[str]:
        """与 engine._handle_anchor_break 同一套纯函数；None=没跌破，交回原流程。"""
        if price >= self.anchor.anchor_price * (1 - params.retrace_min):
            return None
        reclaim = None
        if reclaim_3s is not None:
            try:
                reclaim = reclaim_3s()
            except Exception:
                reclaim = None
        action, new_st = handle_anchor_break(
            self.anchor, price, ts, params.anchor, stage=stage, reclaim_3s=reclaim,
        )
        if action == "none":
            return None
        self.anchor.episode_low = new_st.episode_low
        self.anchor.episode_low_ts = new_st.episode_low_ts
        if action in ("ignore_tol", "term_hold"):
            return "continue"
        if action in ("reset_deep", "reset_anchor"):
            return f"end:{new_st.reset_reason}"
        if strict_active:
            return "end:strict_episode:reanchor_requalify"
        self.anchor = new_st
        self.peak = new_st.anchor_price
        self.stage = "left"
        return "continue"

    def summary(self) -> dict:
        return {
            **self.info,
            "episode_id": self.episode_id,
            "symbol": self.symbol,
            "left_price": self.left_price,
            "left_ts_s": self.left_ts,
            "anchor_price": self.anchor.anchor_price,
            "episode_low": self.anchor.episode_low,
            "reanchor_count": self.anchor.reanchor_count,
            "right_ts_s": self.right_ts,
            "stage": self.stage,
        }


def append_record(row: dict, *, path: Optional[str] = None) -> bool:
    target = path or RECORD_FILE
    try:
        os.makedirs(os.path.dirname(target), exist_ok=True)
        with open(target, "a", encoding="utf-8") as f:
            f.write(json.dumps({"schema": SCHEMA, **row}, ensure_ascii=False, default=str) + "\n")
        return True
    except Exception as exc:
        log.debug("差一点档记账失败(忽略): %s", exc)
        return False


def _paths(state) -> dict:
    paths = getattr(state, "left_near_miss_paths", None)
    if not isinstance(paths, dict):
        paths = {}
        state.left_near_miss_paths = paths
    return paths


def start_path(state, *, key: str, kind: str, symbol: str, price: float,
               record: dict, now: Optional[float] = None) -> bool:
    """建 1 小时价格轨迹；同 key 只建一次。"""
    from core.paper_shadow_path import new_path_track

    if state is None or not key or price <= 0:
        return False
    paths = _paths(state)
    if key in paths:
        return False
    opened = float(now if now is not None else time.time())
    track = new_path_track(
        symbol=symbol, candidate_id=key, entry_price=float(price),
        opened_at=opened, track_until_exit=False,
    )
    track["kind"] = kind
    track["record"] = dict(record)
    paths[key] = track
    return True


def _mark(state, symbol: str) -> float:
    q = (getattr(state, "trade_deques", None) or {}).get(symbol)
    if q:
        try:
            px = float(q[-1].get("price") or 0.0)
            if px > 0:
                return px
        except Exception:
            pass
    es = (getattr(state, "engine_states", None) or {}).get(symbol)
    try:
        px = float(getattr(es, "current_price", 0.0) or 0.0) if es is not None else 0.0
        if px > 0:
            return px
    except (TypeError, ValueError):
        pass
    try:
        px = float((getattr(state, "radar_prices", None) or {}).get(symbol) or 0.0)
        if px > 0:
            return px
    except (TypeError, ValueError):
        pass
    return 0.0


def poll_paths(state, *, now: Optional[float] = None) -> int:
    """推进所有轨迹；跟满 1 小时写一行记录。返回本轮完成数。"""
    from core.paper_shadow_path import path_track_to_snapshot, update_path_track

    paths = getattr(state, "left_near_miss_paths", None)
    if not isinstance(paths, dict) or not paths:
        return 0
    t = float(now if now is not None else time.time())
    finished = 0
    for key, track in list(paths.items()):
        try:
            mark = _mark(state, str(track.get("symbol") or ""))
            if mark > 0:
                update_path_track(track, mark=mark, now=t)
            elif t - float(track.get("opened_at") or t) > 3600.0 + 60.0:
                track["done"] = True
            if not track.get("done"):
                continue
            path = path_track_to_snapshot(track)
            path.pop("path_sparse_samples", None)
            append_record({
                "event": "path_complete",
                "kind": track.get("kind"),
                "key": key,
                **(track.get("record") or {}),
                **path,
            })
            paths.pop(key, None)
            finished += 1
        except Exception as exc:
            log.debug("[%s] 差一点档轨迹推进失败(忽略): %s", track.get("symbol"), exc)
            paths.pop(key, None)
    if finished:
        persist_paths(state, force=True)
    else:
        persist_paths(state)
    return finished


def persist_paths(state, *, force: bool = False, path: Optional[str] = None) -> bool:
    from core.paper_shadow_path import save_paths

    now = time.time()
    last = float(getattr(state, "_left_near_miss_persisted_ts", 0.0) or 0.0)
    if not force and now - last < PERSIST_INTERVAL_S:
        return False
    state._left_near_miss_persisted_ts = now
    return save_paths(getattr(state, "left_near_miss_paths", None) or {}, path=path or PATHS_FILE)


def restore_paths(state, *, path: Optional[str] = None) -> int:
    from core.paper_shadow_path import load_paths

    rows = load_paths(path=path or PATHS_FILE)
    if rows:
        _paths(state).update(rows)
    return len(rows)
