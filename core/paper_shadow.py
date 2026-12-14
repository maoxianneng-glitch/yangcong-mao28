"""影子 A∧B 模拟仓执行器（研究旁路）。

- 入场：Engine `_shadow_record_confirm_B` 旁路入队，不进 `signal_queue` / OMS
- 成交：只读盘口虚拟 fill，永不 `submit_order`
- 出场正仓：本地硬止损 / 微峰 TP / 过窗峰值回撤（对齐实盘，但不挂交易所单）
- 第二线路：过窗后 pxATR（现价×(1−ATR) 只上移）只记账，不平掉正仓
- 账本：`data/paper_shadow_positions.json`（运行记忆）+ `shadow.db.paper_micro_events`
- pxATR 平仓后即使正仓还在，重启也不得复活旁路（v4 事件表 + px_atr_closed）
- 拒点：评分未过门 / 开仓前跳过也拍同口径微观快照（event=reject），不开仓、不进 OMS
"""
from __future__ import annotations

import asyncio
import copy
import json
import logging
import os
import sqlite3
import time
from dataclasses import asdict, dataclass, field
from typing import Any, Optional

from core.paper_shadow_cfg import (
    effective_ab_mins,
    load_paper_shadow_config,
    paper_shadow_entry_ok,
)
from core.r45_exit import (
    compute_r45_trailing_stop,
    micro_peak_handed_to_trail,
    r45_trailing_deferred,
    r45_trailing_should_activate,
    should_auto_partial_close,
    should_micro_peak_close,
    should_stale_partial_close,
)
from core.shadow import ratchet_px_atr_trail

log = logging.getLogger("paper_shadow")


_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_DATA_DIR = os.path.join(_PROJECT_ROOT, "data")
_POS_FILE = os.path.join(_DATA_DIR, "paper_shadow_positions.json")
# 旧纪元只读档案路径：v4 切换后任何代码都不得再写它。
_TRADE_FILE = os.path.join(_DATA_DIR, "paper_shadow_trades.jsonl")
_SHADOW_DB_PATH = os.path.join(_DATA_DIR, "shadow.db")
_OPENED_FILE = os.path.join(_DATA_DIR, "paper_shadow_opened_ids.json")
_REJECTED_FILE = os.path.join(_DATA_DIR, "paper_shadow_rejected_ids.json")
# 评分拒：对照组。operational 跳过（disabled / 已开过）不拍，避免刷屏。
PAPER_GATE_REJECT_REASONS = frozenset({
    "below_a_min", "below_b_min",
    "below_a_min_amp_strict", "below_b_min_amp_strict",
    "trap_hit",
})
# 已过纸仓 A∧B，但 _open_paper 没成交：也是拒点。
PAPER_FILL_REJECT_REASONS = frozenset({
    "delisting", "max_positions", "symbol_open", "live_open", "cooldown",
})
_MAX_REJECT_DRAIN_PER_TICK = 3


def amp1_from_trades(
    trades,
    *,
    now_ts: float | None = None,
    window_s: float = 60.0,
) -> float | None:
    """本分钟振幅 = (H-L)/open；open=窗口内首笔价。样本不足返回 None。"""
    if not trades:
        return None
    now = float(now_ts if now_ts is not None else time.time())
    cutoff = now - float(window_s)
    prices: list[float] = []
    for t in trades:
        try:
            ts = float(t.get("timestamp", 0) or 0)
            px = float(t.get("price", 0) or 0)
        except (TypeError, ValueError, AttributeError):
            continue
        if ts >= cutoff and px > 0:
            prices.append(px)
    if len(prices) < 2:
        return None
    open_px = prices[0]
    if open_px <= 0:
        return None
    return (max(prices) - min(prices)) / open_px


@dataclass
class PaperShadowSignal:
    """Engine → paper_shadow_queue 的开仓意图；拒点走 reject 队列。"""

    symbol: str
    candidate_id: str
    trigger_price: float
    impact_score_A: float
    b_final: float
    signal_strength_S: float
    stage_pre_left: str = ""
    trap_hit: bool = False
    buy_ratio: float = 0.0
    created_at: float = field(default_factory=time.time)
    discovery_source: str = ""
    discovery_id: str = ""
    # 过门瞬间冻结的决策证据。快照是在虚拟成交时才拍的，中间隔着队列延迟和
    # 两次 await 网络调用，引擎 es 可能已被重算或 episode 清空——那时再读就
    # 不是「当初凭什么开这一单」了。这份随信号走，不受后续变化影响。
    gate_snapshot: dict = field(default_factory=dict)
    intent: str = "open"  # open | reject
    reject_reason: str = ""


@dataclass
class PaperShadowPosition:
    """本地模拟持仓；与 state.positions 隔离。"""

    symbol: str
    candidate_id: str
    entry_price: float
    amount: float
    margin_usdt: float
    leverage: float
    opened_at: float
    impact_score_A: float = 0.0
    b_final: float = 0.0
    signal_strength_S: float = 0.0
    stage_pre_left: str = ""
    current_price: float = 0.0
    unrealized_pnl_pct: float = 0.0
    peak_price: float = 0.0
    trailing_active: bool = False
    trailing_stop_price: float = 0.0
    trailing_atr_pct: float = 0.0
    hard_stop_price: float = 0.0
    discovery_source: str = ""
    discovery_id: str = ""
    entry_type: str = "paper_shadow_abs"
    partial_close_done: bool = False
    # 开仓瞬间微观快照（只研究展示；不参与开平仓）
    micro_snapshot: dict = field(default_factory=dict)
    # T+30s / T+60s 跟拍，key 为 "30" / "60"
    micro_followups: dict = field(default_factory=dict)
    # v4 事件表的稳定关联；旧持仓恢复后写 legacy_bridge。
    micro_open_event_id: str = ""
    # 纸仓模拟成交证据；只影响研究盈亏，不参与真钱执行。
    entry_fill_ts_s: float = 0.0
    entry_fill_source: str = ""
    entry_fill_model: str = ""
    entry_fill_fallback_used: bool = False
    entry_book_snapshot_id: str = ""
    entry_book_observed_ts_s: float = 0.0

    @property
    def notional_usdt(self) -> float:
        return float(self.margin_usdt) * float(self.leverage or 1.0)


@dataclass
class PaperPxAtrTrack:
    """同一笔纸仓开仓上的 pxATR 旁路。过窗才接手，不平正仓。"""

    symbol: str
    candidate_id: str
    entry_price: float
    opened_at: float
    margin_usdt: float = 2.0
    leverage: float = 10.0
    atr_pct: float = 0.03
    activation_pct: float = 0.02
    hard_stop_pct: float = 0.03
    active: bool = False
    stop_return: float | None = None
    impact_score_A: float = 0.0
    b_final: float = 0.0


def _freeze_gate_snapshot(
    *,
    engine_state,
    a_score: float,
    b_final: float,
    a_min: float,
    b_min: float,
    amp1: float | None,
    pcfg,
) -> dict[str, Any]:
    """把过门这一瞬间的判据抄成不可变副本。

    引擎的 _shadow_* 属性会被 15s 重算和 episode 重置改写，等虚拟成交时再读
    就已经不是决策时的值。这里抄下来，快照落盘时用它盖掉事后读到的版本。
    """
    out: dict[str, Any] = {
        "gate_ts": time.time(),
        "gate_a_score": float(a_score or 0.0),
        "gate_b_final": float(b_final or 0.0),
        "gate_a_min_base": float(a_min or 0.0),
        "gate_b_min_base": float(b_min or 0.0),
        "gate_amp1": float(amp1) if amp1 is not None else None,
    }
    try:
        a_eff, b_eff, amp_strict = effective_ab_mins(
            a_min=a_min, b_min=b_min, amp1=amp1, cfg=pcfg,
        )
        out["gate_a_min_effective"] = float(a_eff)
        out["gate_b_min_effective"] = float(b_eff)
        out["gate_amp_strict_applied"] = int(bool(amp_strict))
    except Exception:
        pass
    if engine_state is None:
        out["gate_episode_frozen"] = 0
        return out
    for attr, key in (
        ("_shadow_b_core", "gate_b_core"),
        ("_shadow_trap_mult", "gate_trap_mult"),
        ("_shadow_impact_A", "gate_impact_A"),
    ):
        try:
            val = getattr(engine_state, attr, None)
            out[key] = float(val) if val is not None else None
        except (TypeError, ValueError):
            out[key] = None
    for attr, key in (
        ("_shadow_A_parts", "gate_a_components"),
        ("_shadow_b_parts", "gate_b_components"),
        ("_shadow_a_avail", "gate_a_availability"),
        ("_shadow_b_avail", "gate_b_availability"),
    ):
        val = getattr(engine_state, attr, None)
        # 深拷贝：availability 里还嵌着 present dict 和 zeroed 列表，浅拷贝下
        # 引擎若原地改嵌套对象，「冻结」就是假的。这些 dict 都很小，代价可忽略。
        out[key] = copy.deepcopy(val) if isinstance(val, dict) else {}
    # 过门这一瞬间本波还在引擎里；成交/跟拍时 episode 常已 idle。
    for attr, key in (
        ("episode_low", "gate_episode_low"),
        ("episode_low_ts", "gate_episode_low_ts"),
        ("left_time", "gate_left_time"),
        ("anchor_price", "gate_anchor_price"),
        ("peak_price", "gate_episode_peak"),
        ("anchor0", "gate_anchor0"),
    ):
        val = getattr(engine_state, attr, None)
        try:
            out[key] = float(val) if val is not None else None
        except (TypeError, ValueError):
            out[key] = None
    out["gate_episode_frozen"] = int(any(
        out.get(k) not in (None, 0, 0.0)
        for k in ("gate_episode_low", "gate_episode_low_ts", "gate_left_time")
    ))
    return out


def _apply_gate_snapshot(snap: dict, signal, *, state=None) -> dict:
    """把过门冻结值并进快照，并标出与成交时刻读数的偏差。

    不静默覆盖：gate_* 与 engine_* 对不上，说明这段时间引擎重算过，
    该笔的事后读数不可信——这本身就是要能查出来的东西。
    """
    if not isinstance(snap, dict):
        return snap
    gate = getattr(signal, "gate_snapshot", None)
    if not isinstance(gate, dict) or not gate:
        snap["gate_frozen"] = 0
        return snap
    snap.update(gate)
    snap["gate_frozen"] = 1
    gate_ts = gate.get("gate_ts")
    if gate_ts:
        # 过门到虚拟成交的暴露窗口，越长越可能串味
        snap["gate_to_fill_delay_s"] = max(0.0, time.time() - float(gate_ts))
    drifted: list[str] = []
    # 数值项。gate_b_final / trap 也要比：真正过纸仓门的是 b_final 而不是 b_core，
    # 只比 b_core 会漏掉 trap 状态翻转这类同样致命的漂移。
    for gate_key, snap_key in (
        ("gate_b_core", "engine_b_core"),
        ("gate_b_final", "engine_shadow_b_final"),
        ("gate_a_score", "engine_impact_score_A"),
        ("gate_trap_mult", "engine_trap_mult"),
    ):
        gv, sv = gate.get(gate_key), snap.get(snap_key)
        if gv is None and sv is None:
            continue
        # 一侧有值一侧空 = 引擎状态被清过（episode 重置），这本身就是漂移，
        # 早先直接 continue 会把它当成没问题放过去
        if gv is None or sv is None:
            drifted.append(snap_key)
            continue
        try:
            if abs(float(gv) - float(sv)) > 1e-6:
                drifted.append(snap_key)
        except (TypeError, ValueError):
            drifted.append(snap_key)
    # 结构项：分项和可用性掩码。总分可能巧合相同而分项已变，只比总分会漏报。
    for gate_key, snap_key, sub in (
        ("gate_b_availability", "engine_b_present", "present"),
        ("gate_a_availability", "engine_a_present", "present"),
        ("gate_a_components", "engine_a_components", None),
        ("gate_b_components", "engine_b_components", None),
    ):
        gv = gate.get(gate_key)
        if not isinstance(gv, dict):
            continue
        want = gv.get(sub) if sub else gv
        if want in (None, {}):
            continue
        if want != snap.get(snap_key):
            drifted.append(snap_key)
    snap["gate_drift_fields"] = sorted(set(drifted))
    snap["gate_drifted"] = int(bool(drifted))
    backfilled = _backfill_engine_from_gate(snap, gate)
    snap["engine_from_gate_backfill"] = backfilled
    try:
        from core.paper_shadow_micro import restore_episode_from_gate
        restore_episode_from_gate(snap)
    except Exception:
        pass
    if state is not None:
        try:
            from core.paper_shadow_micro import annotate_paper_local_research
            annotate_paper_local_research(
                snap,
                state=state,
                symbol=str(getattr(signal, "symbol", "") or snap.get("symbol") or ""),
            )
        except Exception:
            pass
    return snap


def _engine_slot_empty(val) -> bool:
    return val is None or val == "" or val == {} or val == []


def _backfill_engine_from_gate(snap: dict, gate: dict) -> list[str]:
    """成交时引擎已 idle，用过门冻结填可读的 engine_*。不盖掉已有读数。

    漂移仍留在 gate_drifted：分析能看分项，也能看出这是回填不是当场算的。
    """
    if not isinstance(snap, dict) or not isinstance(gate, dict):
        return []
    try:
        from core.paper_shadow_micro import _clear_missing
    except Exception:
        def _clear_missing(out, *keys):  # type: ignore[misc]
            drop = set(keys)
            out["missing"] = [m for m in (out.get("missing") or []) if m not in drop]

    filled: list[str] = []

    def _fill_num(gate_key: str, snap_key: str) -> None:
        if not _engine_slot_empty(snap.get(snap_key)):
            return
        gv = gate.get(gate_key)
        if gv is None:
            return
        snap[snap_key] = gv
        filled.append(snap_key)
        _clear_missing(snap, snap_key)

    _fill_num("gate_b_core", "engine_b_core")
    _fill_num("gate_b_final", "engine_shadow_b_final")
    _fill_num("gate_a_score", "engine_impact_score_A")
    if _engine_slot_empty(snap.get("engine_impact_score_A")):
        _fill_num("gate_impact_A", "engine_impact_score_A")
    _fill_num("gate_trap_mult", "engine_trap_mult")

    a_avail = gate.get("gate_a_availability")
    if isinstance(a_avail, dict) and a_avail and _engine_slot_empty(snap.get("engine_a_present")):
        snap["engine_a_present"] = dict(a_avail.get("present") or {})
        snap["engine_a_missing_inputs"] = list(a_avail.get("missing_inputs") or [])
        snap["engine_a_max_score_loss"] = a_avail.get("max_score_loss")
        snap["engine_a_reachable_max"] = a_avail.get("reachable_max")
        filled.append("engine_a_present")
        _clear_missing(snap, "engine_a_present")

    b_avail = gate.get("gate_b_availability")
    if isinstance(b_avail, dict) and b_avail and _engine_slot_empty(snap.get("engine_b_avail")):
        snap["engine_b_avail"] = b_avail.get("avail")
        snap["engine_b_avail_full"] = b_avail.get("avail_full")
        snap["engine_b_present"] = dict(b_avail.get("present") or {})
        snap["engine_b_zeroed_in_denom"] = list(b_avail.get("zeroed_in_denom") or [])
        snap["engine_b_missing_weight_ratio"] = b_avail.get("missing_weight_ratio")
        snap["engine_b_absorb_mode"] = str(b_avail.get("absorb_mode") or "")
        snap["engine_b_flush"] = (
            int(bool(b_avail.get("flush"))) if b_avail.get("flush") is not None else None
        )
        snap["engine_b_book_src"] = str(b_avail.get("book_src") or "")
        snap["engine_b_oi_src"] = str(b_avail.get("oi_src") or "")
        filled.append("engine_b_avail")
        _clear_missing(snap, "engine_b_avail")

    a_parts = gate.get("gate_a_components")
    if isinstance(a_parts, dict) and a_parts and _engine_slot_empty(snap.get("engine_a_components")):
        snap["engine_a_components"] = dict(a_parts)
        filled.append("engine_a_components")
        _clear_missing(snap, "engine_a_components")
    b_parts = gate.get("gate_b_components")
    if isinstance(b_parts, dict) and b_parts and _engine_slot_empty(snap.get("engine_b_components")):
        snap["engine_b_components"] = dict(b_parts)
        filled.append("engine_b_components")
        _clear_missing(snap, "engine_b_components")
    return sorted(set(filled))


def _discovery_pair(state, symbol: str) -> tuple[str, str]:
    meta = (getattr(state, "pool_discovery_meta", None) or {}).get(symbol) or {}
    if not isinstance(meta, dict):
        meta = {}
    source = str(meta.get("source") or meta.get("discovery_source") or "")
    disc = str(
        meta.get("discovery_id")
        or (getattr(state, "research_discovery_ids", None) or {}).get(symbol)
        or ""
    )
    return source, disc


def _reject_queue_and_ids(state):
    """拒点队列未接线就跳过采集，绝不挡开仓路径。"""
    q = getattr(state, "paper_shadow_reject_queue", None)
    ids = getattr(state, "paper_shadow_rejected_ids", None)
    if q is None or not hasattr(q, "put_nowait"):
        return None, None
    if not isinstance(ids, set):
        return None, None
    return q, ids


def _try_enqueue_paper_reject(
    state,
    *,
    symbol: str,
    candidate_id: str,
    price: float,
    a_score: float,
    b_final: float,
    s_score: float,
    a_min: float,
    b_min: float,
    stage_pre_left: str | None,
    trap_hit: bool,
    buy_ratio: float,
    amp1: float | None,
    engine_state,
    pcfg,
    reason: str,
) -> None:
    """评分拒点入独立队列。失败忽略，返回值不影响 try_enqueue 的开仓判定。"""
    try:
        if reason not in PAPER_GATE_REJECT_REASONS:
            return
        if not candidate_id:
            return
        q, rejected = _reject_queue_and_ids(state)
        if q is None or rejected is None:
            return
        if candidate_id in rejected:
            return
        opened = getattr(state, "paper_shadow_opened_ids", None)
        if isinstance(opened, set) and candidate_id in opened:
            return
        source, disc = _discovery_pair(state, symbol)
        sig = PaperShadowSignal(
            symbol=symbol,
            candidate_id=candidate_id,
            trigger_price=float(price),
            impact_score_A=float(a_score),
            b_final=float(b_final),
            signal_strength_S=float(s_score),
            stage_pre_left=str(stage_pre_left or ""),
            trap_hit=bool(trap_hit),
            buy_ratio=float(buy_ratio or 0.0),
            discovery_source=source,
            discovery_id=disc,
            gate_snapshot=_freeze_gate_snapshot(
                engine_state=engine_state,
                a_score=a_score, b_final=b_final,
                a_min=a_min, b_min=b_min, amp1=amp1, pcfg=pcfg,
            ),
            intent="reject",
            reject_reason=str(reason),
        )
        q.put_nowait(sig)
        rejected.add(candidate_id)
    except asyncio.QueueFull:
        log.debug("[%s] paper_shadow 拒点队列满，跳过快照", symbol)
    except Exception as exc:
        log.debug("[%s] paper_shadow 拒点入队跳过: %s", symbol, exc)


def try_enqueue_paper_shadow(
    state,
    *,
    symbol: str,
    candidate_id: str,
    price: float,
    a_score: float,
    b_final: float,
    s_score: float,
    a_min: float,
    b_min: float,
    stage_pre_left: str | None,
    trap_hit: bool,
    buy_ratio: float = 0.0,
    amp1: float | None = None,
    engine_state=None,
) -> bool:
    """同步旁路：A∧B 过门则入队。失败只打 debug，绝不抛到 Engine 主路径。"""
    try:
        pcfg = load_paper_shadow_config()
        try:
            from core.live_micro import maybe_record_live_reject
            _, live_discovery_id = _discovery_pair(state, symbol)
            maybe_record_live_reject(
                state,
                symbol=symbol,
                candidate_id=str(candidate_id or ""),
                price=float(price or 0.0),
                a_score=float(a_score or 0.0),
                b_final=float(b_final or 0.0),
                s_score=float(s_score or 0.0),
                stage_pre_left=stage_pre_left,
                trap_hit=bool(trap_hit),
                amp1=amp1,
                discovery_id=live_discovery_id,
                engine_state=engine_state,
            )
        except Exception:
            pass
        if not pcfg.enabled:
            return False
        ok, reason = paper_shadow_entry_ok(
            a_score=a_score,
            b_final=b_final,
            a_min=a_min,
            b_min=b_min,
            stage_pre_left=stage_pre_left,
            trap_hit=trap_hit,
            amp1=amp1,
            cfg=pcfg,
        )
        if not ok:
            if reason in ("below_a_min_amp_strict", "below_b_min_amp_strict"):
                log.info(
                    "[%s] 🚫 高振幅加严拒开 | %s A=%.2f B=%.3f amp1=%.1f%%",
                    symbol, reason, a_score, b_final,
                    (float(amp1) * 100.0) if amp1 is not None else -1.0,
                )
            _try_enqueue_paper_reject(
                state,
                symbol=symbol,
                candidate_id=candidate_id,
                price=price,
                a_score=a_score,
                b_final=b_final,
                s_score=s_score,
                a_min=a_min,
                b_min=b_min,
                stage_pre_left=stage_pre_left,
                trap_hit=trap_hit,
                buy_ratio=buy_ratio,
                amp1=amp1,
                engine_state=engine_state,
                pcfg=pcfg,
                reason=reason,
            )
            return False
        if not candidate_id:
            return False
        opened = getattr(state, "paper_shadow_opened_ids", None)
        if opened is not None and candidate_id in opened:
            return False
        positions = getattr(state, "paper_shadow_positions", None) or {}
        if any(getattr(p, "candidate_id", "") == candidate_id for p in positions.values()):
            return False
        if any(getattr(p, "symbol", "") == symbol for p in positions.values()):
            return False  # 同币已有纸仓
        q = getattr(state, "paper_shadow_queue", None)
        if q is None:
            return False
        meta = (getattr(state, "pool_discovery_meta", None) or {}).get(symbol) or {}
        sig = PaperShadowSignal(
            symbol=symbol,
            candidate_id=candidate_id,
            trigger_price=float(price),
            impact_score_A=float(a_score),
            b_final=float(b_final),
            signal_strength_S=float(s_score),
            stage_pre_left=str(stage_pre_left or ""),
            trap_hit=bool(trap_hit),
            buy_ratio=float(buy_ratio or 0.0),
            # scanner 写进 pool_discovery_meta 的权威键是 source；
            # discovery_source 只作兼容读取，别处若写过旧名不至于再丢
            discovery_source=str(
                meta.get("source") or meta.get("discovery_source") or ""
            ),
            discovery_id=str(
                meta.get("discovery_id")
                or (getattr(state, "research_discovery_ids", None) or {}).get(symbol)
                or ""
            ),
            gate_snapshot=_freeze_gate_snapshot(
                engine_state=engine_state,
                a_score=a_score, b_final=b_final,
                a_min=a_min, b_min=b_min, amp1=amp1, pcfg=pcfg,
            ),
        )
        q.put_nowait(sig)
        log.info(
            "[%s] 📝 影子纸仓信号入队 | A=%.2f B=%.3f S=%.2f cid=%s",
            symbol, a_score, b_final, s_score, candidate_id[:12],
        )
        return True
    except asyncio.QueueFull:
        log.warning("[%s] paper_shadow 队列满，丢弃信号", symbol)
        return False
    except Exception as exc:
        log.debug("[%s] paper_shadow 入队跳过: %s", symbol, exc)
        return False


def _ensure_data_dir() -> None:
    os.makedirs(_DATA_DIR, exist_ok=True)


def load_opened_ids() -> set[str]:
    try:
        with open(_OPENED_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        if isinstance(raw, list):
            return {str(x) for x in raw if x}
        if isinstance(raw, dict):
            return {str(x) for x in (raw.get("ids") or []) if x}
    except FileNotFoundError:
        return set()
    except Exception as exc:
        log.warning("读取 paper_shadow_opened_ids 失败: %s", exc)
    return set()


def save_opened_ids(ids: set[str]) -> None:
    _ensure_data_dir()
    # 只保留最近 5000，避免无限膨胀
    ordered = sorted(ids)[-5000:]
    tmp = _OPENED_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"ids": ordered, "ts": time.time()}, f)
    os.replace(tmp, _OPENED_FILE)


def load_rejected_ids() -> set[str]:
    try:
        with open(_REJECTED_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        if isinstance(raw, list):
            return {str(x) for x in raw if x}
        if isinstance(raw, dict):
            return {str(x) for x in (raw.get("ids") or []) if x}
    except FileNotFoundError:
        return set()
    except Exception as exc:
        log.debug("读取 paper_shadow_rejected_ids 失败: %s", exc)
    return set()


def save_rejected_ids(ids: set[str]) -> None:
    _ensure_data_dir()
    ordered = sorted(ids)[-5000:]
    tmp = _REJECTED_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"ids": ordered, "ts": time.time()}, f)
    os.replace(tmp, _REJECTED_FILE)


def save_positions(
    positions: dict[str, PaperShadowPosition],
    px_atr_tracks: dict[str, PaperPxAtrTrack] | None = None,
    px_atr_closed: set[str] | dict | None = None,
) -> None:
    _ensure_data_dir()
    tracks = px_atr_tracks
    prev_closed: dict[str, float] = {}
    try:
        with open(_POS_FILE, "r", encoding="utf-8") as f:
            prev = json.load(f)
        if tracks is None:
            raw_tracks = prev.get("px_atr_tracks") if isinstance(prev, dict) else {}
            tracks = _tracks_from_raw(raw_tracks)
        prev_closed = _closed_map_from_raw(
            prev.get("px_atr_closed") if isinstance(prev, dict) else None
        )
    except Exception:
        if tracks is None:
            tracks = {}
    closed_map = dict(prev_closed)
    if px_atr_closed is not None:
        now = time.time()
        if isinstance(px_atr_closed, dict):
            for cid, ts in px_atr_closed.items():
                if cid:
                    try:
                        closed_map[str(cid)] = float(ts)
                    except (TypeError, ValueError):
                        closed_map[str(cid)] = now
        else:
            for cid in px_atr_closed:
                if cid and str(cid) not in closed_map:
                    closed_map[str(cid)] = now
    payload = {
        "ts": time.time(),
        "positions": {cid: asdict(pos) for cid, pos in positions.items()},
        "px_atr_tracks": {cid: asdict(tr) for cid, tr in (tracks or {}).items()},
        "px_atr_closed": closed_map,
    }
    tmp = _POS_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    os.replace(tmp, _POS_FILE)


def _closed_map_from_raw(raw) -> dict[str, float]:
    out: dict[str, float] = {}
    if isinstance(raw, dict):
        for cid, ts in raw.items():
            if not cid:
                continue
            try:
                out[str(cid)] = float(ts)
            except (TypeError, ValueError):
                out[str(cid)] = 0.0
    elif isinstance(raw, list):
        for cid in raw:
            if cid:
                out[str(cid)] = 0.0
    return out


def load_px_atr_closed_ids_from_trades() -> set[str]:
    """v4 事件表里已经写过 close_px_atr 的候选。"""
    return {
        str(row.get("candidate_id") or "")
        for row in _query_paper_events(event_kind="close_px_atr", limit=5000)
        if row.get("candidate_id")
    }


def load_px_atr_closed_ids() -> set[str]:
    ids: set[str] = set()
    try:
        with open(_POS_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        ids |= set(_closed_map_from_raw(
            raw.get("px_atr_closed") if isinstance(raw, dict) else None
        ))
    except FileNotFoundError:
        pass
    except Exception as exc:
        log.debug("读取 px_atr_closed 失败: %s", exc)
    ids |= load_px_atr_closed_ids_from_trades()
    return ids


def reattach_px_atr_tracks(
    positions: dict[str, PaperShadowPosition],
    tracks: dict[str, PaperPxAtrTrack],
    *,
    closed_ids: set[str],
    cfg=None,
) -> dict[str, PaperPxAtrTrack]:
    """只给从未建轨、也从未 close_px_atr 的正仓补旁路。已平过的不复活。"""
    out = dict(tracks or {})
    for cid in list(out):
        if cid in closed_ids:
            out.pop(cid, None)
    for cid, pos in (positions or {}).items():
        if cid in out or cid in closed_ids:
            continue
        hs = 0.0
        if pos.entry_price > 0 and pos.hard_stop_price > 0:
            hs = 1.0 - float(pos.hard_stop_price) / float(pos.entry_price)
        out[cid] = PaperPxAtrTrack(
            symbol=pos.symbol,
            candidate_id=cid,
            entry_price=pos.entry_price,
            opened_at=pos.opened_at,
            margin_usdt=pos.margin_usdt,
            leverage=pos.leverage,
            atr_pct=float(pos.trailing_atr_pct or 0.03),
            activation_pct=float(getattr(cfg, "trailing_activation_pct", 0.02) or 0.02),
            hard_stop_pct=hs or 0.03,
            impact_score_A=pos.impact_score_A,
            b_final=pos.b_final,
        )
    return out


def _tracks_from_raw(rows) -> dict[str, PaperPxAtrTrack]:
    out: dict[str, PaperPxAtrTrack] = {}
    if not isinstance(rows, dict):
        return out
    fields = PaperPxAtrTrack.__dataclass_fields__
    for cid, row in rows.items():
        if not isinstance(row, dict):
            continue
        try:
            out[str(cid)] = PaperPxAtrTrack(**{k: row[k] for k in fields if k in row})
        except TypeError:
            continue
    return out


def load_paper_shadow_disk() -> tuple[dict[str, PaperShadowPosition], dict[str, PaperPxAtrTrack]]:
    try:
        with open(_POS_FILE, "r", encoding="utf-8") as f:
            raw = json.load(f)
        rows = raw.get("positions") if isinstance(raw, dict) else {}
        out: dict[str, PaperShadowPosition] = {}
        for cid, row in (rows or {}).items():
            if not isinstance(row, dict):
                continue
            try:
                out[str(cid)] = PaperShadowPosition(**{
                    k: row[k] for k in PaperShadowPosition.__dataclass_fields__ if k in row
                })
            except TypeError:
                continue
        tracks = _tracks_from_raw(raw.get("px_atr_tracks") if isinstance(raw, dict) else {})
        return out, tracks
    except FileNotFoundError:
        return {}, {}
    except Exception as exc:
        log.warning("读取 paper_shadow_positions 失败: %s", exc)
        return {}, {}


def _paper_health_state(state) -> dict:
    health = getattr(state, "paper_micro_v4_health", None) if state is not None else None
    if not isinstance(health, dict):
        health = {
            "schema": "paper_micro_event_v4",
            "events_committed": 0,
            "write_errors": 0,
            "last_error": "",
            "jsonl_archived": True,
        }
        if state is not None:
            try:
                state.paper_micro_v4_health = health
            except Exception:
                pass
    return health


def append_trade(record: dict[str, Any], *, state=None, cfg=None) -> str:
    """兼容调用名：从 v4 起只写 SQLite，绝不再追加旧 JSONL。"""
    item = dict(record or {})
    item.setdefault("ts", time.time())
    item.setdefault("event_ts_s", item["ts"])
    item.setdefault("capture_started_ts_s", item["event_ts_s"])
    item.setdefault("capture_completed_ts_s", time.time())
    item.setdefault("origin", "paper_shadow_abs")
    item.setdefault("book_source", "paper")
    health = _paper_health_state(state)
    try:
        from core.paper_micro_v4 import build_event_row
        from core.paper_shadow_micro import paper_research_lock

        lock = paper_research_lock(state, cfg)
        row = build_event_row(item, lock=lock)
        store = getattr(state, "research_store", None) if state is not None else None
        if store is None or not hasattr(store, "record_paper_micro_event"):
            raise RuntimeError("research_store_unavailable")
        confirmed = (
            getattr(store, "record_paper_micro_event_confirmed", None)
            if getattr(type(store), "record_paper_micro_event_confirmed", None) is not None
            else None
        )
        written = (
            confirmed(row) if callable(confirmed)
            else store.record_paper_micro_event(row)
        )
        if int(written or 0) != 1 and not bool(
            getattr(store, "paper_micro_event_exists", lambda _event_id: False)(
                str(row.get("event_id") or "")
            )
        ):
            raise RuntimeError("paper_micro_event_not_committed")
        health["events_committed"] = int(health.get("events_committed") or 0) + 1
        health["last_event_ts_s"] = float(row.get("event_ts_s") or time.time())
        health["last_event_kind"] = str(row.get("event_kind") or "")
        health["last_error"] = ""
        if row.get("event_kind") in {"open", "reject"}:
            observer = getattr(state, "microstructure_observer", None)
            start_episode = getattr(observer, "start_paper_episode", None)
            if callable(start_episode):
                start_episode(
                    candidate_id=str(row.get("candidate_id") or ""),
                    discovery_id=str(row.get("discovery_id") or ""),
                    symbol=str(row.get("symbol") or ""),
                    event_kind=str(row.get("event_kind") or ""),
                    event_ts_s=float(row.get("event_ts_s") or time.time()),
                    event_id=str(row.get("event_id") or ""),
                    reference_price=row.get("reference_price"),
                    normalizers=(
                        item.get("micro_snapshot")
                        if isinstance(item.get("micro_snapshot"), dict) else {}
                    ),
                    book_source=str(row.get("book_source") or item.get("book_source") or "paper"),
                )
        return str(row.get("event_id") or "")
    except Exception as exc:
        health["write_errors"] = int(health.get("write_errors") or 0) + 1
        health["last_error"] = str(exc)
        log.warning("纸仓 v4 研究事件写入失败（不影响纸仓/交易）: %s", exc)
        return ""


def _query_paper_events(
    *,
    event_kind: str = "",
    candidate_id: str = "",
    event_id: str = "",
    book_source: str = "paper",
    limit: int = 100,
    ascending: bool = False,
    store=None,
) -> list[dict]:
    if store is not None and hasattr(store, "query_paper_micro_events"):
        try:
            return store.query_paper_micro_events(
                event_kind=event_kind,
                candidate_id=candidate_id,
                event_id=event_id,
                book_source=book_source,
                limit=limit,
                ascending=ascending,
                current_epoch=True,
            )
        except Exception:
            return []
    if not os.path.exists(_SHADOW_DB_PATH):
        return []
    conn = None
    try:
        uri = f"file:{os.path.abspath(_SHADOW_DB_PATH)}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=0.5)
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='paper_micro_events'"
        ).fetchone()
        if exists is None:
            return []
        sql = "SELECT * FROM paper_micro_events WHERE 1=1"
        params: list[object] = []
        cutover_row = conn.execute(
            "SELECT value_json FROM paper_micro_meta WHERE key='cutover_ts_s'"
        ).fetchone()
        if cutover_row:
            try:
                cutover = float(json.loads(cutover_row[0]))
            except (TypeError, ValueError, json.JSONDecodeError):
                cutover = 0.0
            sql += " AND COALESCE(collection_started_ts_s,0)>=?"
            params.append(cutover)
        for column, value in (
            ("event_kind", event_kind), ("candidate_id", candidate_id), ("event_id", event_id),
        ):
            if value:
                sql += f" AND {column}=?"
                params.append(str(value))
        if book_source:
            sql += " AND COALESCE(book_source,'paper')=?"
            params.append(str(book_source))
        sql += " ORDER BY event_ts_s " + ("ASC" if ascending else "DESC") + " LIMIT ?"
        params.append(max(1, min(int(limit), 5000)))
        cur = conn.execute(sql, params)
        columns = [col[0] for col in cur.description]
        from core.shadow import ResearchStore
        return [ResearchStore._decode_paper_micro_row(columns, raw) for raw in cur.fetchall()]
    except Exception:
        return []
    finally:
        if conn is not None:
            conn.close()


def _event_record(row: dict) -> dict:
    payload = dict(row.get("event_payload") or {})
    kind = str(row.get("event_kind") or "")
    payload.update({
        "event": {"exit": "close", "followup": "micro_followup"}.get(kind, kind),
        "event_id": row.get("event_id"),
        "candidate_id": row.get("candidate_id"),
        "discovery_id": row.get("discovery_id"),
        "symbol": row.get("symbol"),
        "ts": row.get("event_ts_s"),
        "event_ts_s": row.get("event_ts_s"),
        "open_event_id": row.get("open_event_id"),
        "source_event_id": row.get("source_event_id"),
        "scheduled_offset_s": row.get("scheduled_offset_s"),
        "actual_offset_s": row.get("actual_offset_s"),
        "pnl_return_ratio": row.get("pnl_return_ratio"),
        "pnl_usdt": row.get("pnl_usdt"),
        "gross_pnl_return_ratio": row.get("gross_pnl_return_ratio"),
        "net_pnl_return_ratio": row.get("net_pnl_return_ratio"),
        "net_pnl_usdt": row.get("net_pnl_usdt"),
        "fees_usdt": row.get("fees_usdt"),
        "fill_source": row.get("fill_source"),
        "fill_model": row.get("fill_model"),
        "fill_fallback_used": row.get("fill_fallback_used"),
        "fill_book_snapshot_id": row.get("fill_book_snapshot_id"),
        "code_version": row.get("code_version"),
        "config_hash": row.get("config_hash"),
        "snapshot_schema": row.get("snapshot_schema"),
    })
    snapshot = row.get("snapshot") if isinstance(row.get("snapshot"), dict) else {}
    if kind == "exit":
        payload["micro_exit_snapshot"] = snapshot
    else:
        payload["micro_snapshot"] = snapshot
    return payload


def load_recent_open_trades(
    *, limit: int = 12, store=None, book_source: str = "paper",
) -> list[dict[str, Any]]:
    return [
        _event_record(row)
        for row in _query_paper_events(
            event_kind="open", limit=limit, store=store, book_source=book_source,
        )
    ]


def load_candidate_followups(
    candidate_id: str, *, store=None, book_source: str = "paper",
) -> dict[str, dict]:
    rows = _query_paper_events(
        event_kind="followup", candidate_id=candidate_id, limit=20,
        ascending=True, store=store, book_source=book_source,
    )
    return {
        str(int(float(row.get("scheduled_offset_s") or 0))): dict(row.get("snapshot") or {})
        for row in rows
    }


def load_recent_close_trades(*, limit: int = 20, store=None, book_source: str = "paper") -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for row in _query_paper_events(
        event_kind="exit", limit=limit, store=store, book_source=book_source,
    ):
        record = _event_record(row)
        open_rows = _query_paper_events(
            event_id=str(row.get("open_event_id") or ""), limit=1, store=store,
            book_source=book_source,
        )
        record["micro_snapshot"] = dict(open_rows[0].get("snapshot") or {}) if open_rows else {}
        record["micro_followups"] = load_candidate_followups(
            str(row.get("candidate_id") or ""), store=store, book_source=book_source,
        )
        out.append(record)
    return out


def load_recent_reject_outcomes(*, limit: int = 20, store=None, book_source: str = "paper") -> list[dict[str, Any]]:
    """返回拒点瞬间与 T+60 结果的成对证据；只读当前采集纪元。"""
    out: list[dict[str, Any]] = []
    for row in _query_paper_events(
        event_kind="reject_outcome", limit=limit, store=store, book_source=book_source,
    ):
        record = _event_record(row)
        source_rows = _query_paper_events(
            event_id=str(row.get("source_event_id") or ""), limit=1, store=store,
            book_source=book_source,
        )
        source = source_rows[0] if source_rows else {}
        record["reject_snapshot"] = dict(source.get("snapshot") or {})
        record["outcome_snapshot"] = dict(row.get("snapshot") or {})
        record["reject_reason"] = str(source.get("reason") or "")
        record["rejected_at"] = source.get("event_ts_s")
        out.append(record)
    return out


def summarize_close_trades(
    *, store=None, book_source: str = "paper", since_event_ts: float | None = None,
) -> dict[str, Any]:
    if store is not None and hasattr(store, "summarize_paper_micro_exits"):
        try:
            return store.summarize_paper_micro_exits(
                book_source=book_source, since_event_ts=since_event_ts,
            )
        except Exception:
            pass
    rows = _query_paper_events(event_kind="exit", limit=5000, book_source=book_source)
    if since_event_ts is not None:
        rows = [
            row for row in rows
            if float(row.get("event_ts_s") or 0.0) >= float(since_event_ts)
        ]
    pnls = [float(row.get("pnl_usdt") or 0.0) for row in rows]
    net_pnls = [
        float(row.get("net_pnl_usdt") or 0.0)
        for row in rows
    ]
    return {
        "close_count": len(pnls),
        "labeled_close_count": sum(row.get("net_pnl_usdt") is not None for row in rows),
        "unlabeled_close_count": sum(row.get("net_pnl_usdt") is None for row in rows),
        "win_count": sum(pnl > 0 for pnl in pnls),
        "realized_pnl_usdt": round(sum(pnls), 6),
        "net_realized_pnl_usdt": round(sum(net_pnls), 6),
        "net_win_count": sum(pnl > 0 for pnl in net_pnls),
    }


def micro_snapshot_for_candidate(
    candidate_id: str, *, store=None, book_source: str = "paper",
) -> dict:
    if not candidate_id:
        return {}
    rows = _query_paper_events(
        event_kind="open", candidate_id=candidate_id, limit=1, store=store,
        book_source=book_source,
    )
    if not rows and book_source == "paper":
        rows = _query_paper_events(
            event_kind="legacy_bridge", candidate_id=candidate_id, limit=1, store=store,
            book_source=book_source,
        )
    return dict(rows[0].get("snapshot") or {}) if rows else {}


async def _paper_fill(
    exchange,
    state,
    symbol: str,
    margin_usdt: float,
    leverage: float,
    fallback_price: float,
) -> tuple[float, float, dict]:
    """用共享原子盘口做纸仓虚拟成交；缺帧不成交，深度不足只成交可见部分。"""
    lev = leverage if leverage and leverage > 0 else 1.0
    requested_ts_s = time.time()
    notional = float(margin_usdt) * lev
    book: dict = {}
    try:
        from core.paper_shadow_micro import atomic_paper_book_snapshot
        # left_foot 会唤醒墙批量订阅；给公开盘口最多 1 秒建立首帧。
        for attempt in range(11):
            observed_at_s = time.time()
            book = atomic_paper_book_snapshot(
                state, symbol, now=observed_at_s,
                simulated_notional_usdt=notional,
            )
            if str(book.get("book_status") or "") in {"ok", "partial"}:
                requested_ts_s = observed_at_s
                break
            if attempt < 10:
                await asyncio.sleep(0.1)
        if str(book.get("book_status") or "") in {"ok", "partial"}:
            fill_price = float(
                book.get("paper_buy_vwap_price")
                or book.get("best_ask_price") or 0.0
            )
            fill_ratio = book.get("paper_buy_fill_ratio")
            fallback_used = 0
            fill_model = str(
                book.get("paper_execution_model") or "best_quote_only"
            )
            if fill_ratio is not None and 0.0 <= float(fill_ratio) < 1.0:
                filled_notional = notional * float(fill_ratio)
                amount = (
                    filled_notional / fill_price if fill_price > 0 else 0.0
                )
                fill_model = "depth_partial_v1"
            else:
                filled_notional = notional
                amount = notional / fill_price if fill_price > 0 else 0.0
            try:
                amount = float(exchange.amount_to_precision(symbol, amount))
            except Exception:
                amount = float(f"{amount:.8f}")
            if amount > 0 and fill_price > 0:
                evidence = {
                    "fill_ts_s": requested_ts_s,
                    "fill_observed_ts_s": book.get("book_observed_ts_s"),
                    "fill_source": str(book.get("book_source") or ""),
                    "fill_model": fill_model,
                    "fill_fallback_used": fallback_used,
                    "fill_book_snapshot_id": str(book.get("book_snapshot_id") or ""),
                    "fill_book_status": str(book.get("book_status") or ""),
                    "fill_ratio": book.get("paper_buy_fill_ratio"),
                    "filled_notional_usdt": filled_notional,
                    "book_snapshot": book,
                }
                return amount, fill_price, evidence
    except Exception as exc:
        log.debug("[%s] paper_shadow 原子盘口失败，不虚构成交: %s", symbol, exc)
    return 0.0, 0.0, {
        "fill_ts_s": requested_ts_s,
        "fill_observed_ts_s": None,
        "fill_source": "missing",
        "fill_model": "unfilled_missing_book",
        "fill_fallback_used": 0,
        "fill_book_snapshot_id": "",
        "fill_book_status": str(book.get("book_status") or "missing"),
        "fill_ratio": 0.0,
        "filled_notional_usdt": 0.0,
        "book_snapshot": book,
    }


def _paper_exit_fill(
    state, symbol: str, *, amount: float, fallback_price: float,
) -> tuple[float, dict]:
    """纸仓退出按同一原子帧买盘估可执行价；风控触发价仍沿用原逻辑。"""
    requested_ts_s = time.time()
    notional = max(0.0, float(amount or 0.0) * float(fallback_price or 0.0))
    book: dict = {}
    try:
        from core.paper_shadow_micro import atomic_paper_book_snapshot
        book = atomic_paper_book_snapshot(
            state, symbol, now=requested_ts_s,
            simulated_notional_usdt=notional or None,
        )
        if str(book.get("book_status") or "") in {"ok", "partial"}:
            price = float(
                book.get("paper_sell_vwap_price")
                or book.get("best_bid_price") or 0.0
            )
            fill_ratio = book.get("paper_sell_fill_ratio")
            fallback_used = 0
            fill_model = str(
                book.get("paper_execution_model") or "best_quote_only"
            )
            if fill_ratio is not None and 0.0 <= float(fill_ratio) < 1.0:
                filled_notional = notional * float(fill_ratio)
                filled_qty = (
                    filled_notional / price if price > 0 else 0.0
                )
                remaining_qty = max(0.0, float(amount or 0.0) - filled_qty)
                proceeds = filled_notional + remaining_qty * float(fallback_price or 0.0)
                price = proceeds / float(amount) if float(amount or 0.0) > 0 else 0.0
                fallback_used = 1
                fill_model = "depth_partial_plus_mark_fallback_v1"
            if price > 0:
                return price, {
                    "fill_ts_s": requested_ts_s,
                    "fill_observed_ts_s": book.get("book_observed_ts_s"),
                    "fill_source": str(book.get("book_source") or ""),
                    "fill_model": fill_model,
                    "fill_fallback_used": fallback_used,
                    "fill_book_snapshot_id": str(book.get("book_snapshot_id") or ""),
                    "fill_book_status": str(book.get("book_status") or ""),
                    "fill_ratio": book.get("paper_sell_fill_ratio"),
                    "book_snapshot": book,
                }
    except Exception as exc:
        log.debug("[%s] paper_shadow 退出原子盘口失败: %s", symbol, exc)
    return float(fallback_price or 0.0), {
        "fill_ts_s": requested_ts_s,
        "fill_observed_ts_s": None,
        "fill_source": "mark_price_fallback",
        "fill_model": "mark_price_fallback",
        "fill_fallback_used": 1,
        "fill_book_snapshot_id": "",
        "fill_book_status": str(book.get("book_status") or "missing"),
        "fill_ratio": None,
        "book_snapshot": book,
    }


async def _calc_atr_pct(exchange, symbol: str, cfg) -> float:
    from core.atr import calc_trailing_atr_pct
    try:
        klines = await exchange.fetch_ohlcv(symbol, timeframe="1m", limit=60)
        return float(calc_trailing_atr_pct(klines, cfg))
    except Exception:
        return float(getattr(cfg, "trailing_min_pct", 0.02) or 0.02)


def _mark_price_from_state(state, symbol: str) -> Optional[float]:
    q = (getattr(state, "trade_deques", None) or {}).get(symbol)
    if q:
        try:
            last = q[-1]
            px = last.get("price") if isinstance(last, dict) else None
            if px and float(px) > 0:
                return float(px)
        except Exception:
            pass
    return None


async def _resolve_mark(exchange, state, symbol: str, fallback: float) -> float:
    px = _mark_price_from_state(state, symbol)
    if px and px > 0:
        return px
    try:
        t = await exchange.fetch_ticker(symbol)
        for key in ("last", "close", "mark", "info"):
            if key == "info" and isinstance(t.get("info"), dict):
                m = t["info"].get("markPrice")
                if m:
                    return float(m)
                continue
            v = t.get(key)
            if v:
                return float(v)
    except Exception:
        pass
    return float(fallback or 0.0)


def _record_paper_reject(
    state,
    signal: PaperShadowSignal,
    *,
    cfg=None,
    skip_reason: str = "",
    already_reserved: bool = False,
) -> bool:
    """拍拒点同口径微观快照并落账本。不开仓、不建路径、不进 OMS。"""
    try:
        cid = str(getattr(signal, "candidate_id", "") or "")
        if not cid:
            return False
        rejected = getattr(state, "paper_shadow_rejected_ids", None)
        if not isinstance(rejected, set):
            rejected = set()
            try:
                state.paper_shadow_rejected_ids = rejected
            except Exception:
                pass
        opened = getattr(state, "paper_shadow_opened_ids", None)
        if isinstance(opened, set) and cid in opened:
            return False
        if not already_reserved:
            if cid in rejected:
                return False
            rejected.add(cid)
        reason = str(
            skip_reason or getattr(signal, "reject_reason", "") or "reject"
        )
        symbol = str(getattr(signal, "symbol", "") or "")
        px = float(getattr(signal, "trigger_price", 0.0) or 0.0)
        micro_snap: dict = {}
        capture_started_ts_s = time.time()
        try:
            from core.paper_shadow_micro import build_paper_micro_snapshot
            micro_snap = build_paper_micro_snapshot(
                state, symbol,
                entry_price=px,
                kind="reject",
                mark_price=px or None,
                cfg=cfg,
                ref_snap=getattr(signal, "gate_snapshot", None),
            )
        except Exception as exc:
            log.debug("[%s] 拒点微观快照失败(忽略): %s", symbol, exc)
            try:
                from core.paper_shadow_micro import _SNAPSHOT_SCHEMA as _schema
            except Exception:
                _schema = ""
            micro_snap = {
                "schema": _schema, "error": str(exc), "snap_kind": "reject",
            }
        try:
            micro_snap = _apply_gate_snapshot(micro_snap, signal, state=state)
        except Exception:
            pass
        if isinstance(micro_snap, dict):
            micro_snap["reject_reason"] = reason
            micro_snap["snap_kind"] = "reject"
        capture_completed_ts_s = time.time()
        append_trade({
            "event": "reject",
            "symbol": symbol,
            "candidate_id": cid,
            "reason": reason,
            "trigger_price": px,
            "impact_score_A": float(getattr(signal, "impact_score_A", 0.0) or 0.0),
            "b_final": float(getattr(signal, "b_final", 0.0) or 0.0),
            "signal_strength_S": float(
                getattr(signal, "signal_strength_S", 0.0) or 0.0
            ),
            "discovery_source": str(getattr(signal, "discovery_source", "") or ""),
            "discovery_id": str(getattr(signal, "discovery_id", "") or ""),
            "micro_snapshot": micro_snap,
            "event_ts_s": capture_started_ts_s,
            "capture_started_ts_s": capture_started_ts_s,
            "capture_completed_ts_s": capture_completed_ts_s,
            "scheduled_offset_s": 0.0,
            "actual_offset_s": 0.0,
        }, state=state, cfg=cfg)
        try:
            save_rejected_ids(rejected)
        except Exception:
            pass
        return True
    except Exception as exc:
        log.debug("paper_shadow 拒点记账失败(忽略): %s", exc)
        return False


def _drain_paper_rejects(state, cfg, *, limit: int = _MAX_REJECT_DRAIN_PER_TICK) -> None:
    q = getattr(state, "paper_shadow_reject_queue", None)
    if q is None or not hasattr(q, "get_nowait"):
        return
    n = 0
    cap = max(1, int(limit or _MAX_REJECT_DRAIN_PER_TICK))
    while n < cap:
        try:
            sig = q.get_nowait()
        except asyncio.QueueEmpty:
            return
        try:
            _record_paper_reject(state, sig, cfg=cfg, already_reserved=True)
        except Exception as exc:
            log.debug("paper_shadow 拒点快照失败(忽略): %s", exc)
        n += 1


def _should_reject_open(state, cfg, pcfg, signal: PaperShadowSignal) -> str:
    if not pcfg.enabled:
        return "disabled"
    dg = getattr(state, "delist_guard", None)
    if dg is not None and hasattr(dg, "is_delisting"):
        try:
            if dg.is_delisting(signal.symbol):
                return "delisting"
        except Exception:
            pass
    positions: dict = getattr(state, "paper_shadow_positions", {}) or {}
    if len(positions) >= int(pcfg.max_positions):
        return "max_positions"
    if any(p.symbol == signal.symbol for p in positions.values()):
        return "symbol_open"
    if signal.candidate_id in (getattr(state, "paper_shadow_opened_ids", None) or set()):
        return "already_opened"
    if not pcfg.allow_when_live_open:
        live = getattr(state, "positions", None) or {}
        if signal.symbol in live:
            return "live_open"
    # 同币冷却（纸仓自己的）
    cool = float(pcfg.cooldown_seconds or 0)
    if cool > 0:
        last = (getattr(state, "paper_shadow_symbol_cooldown", None) or {}).get(signal.symbol)
        if last and time.time() - float(last) < cool:
            return "cooldown"
    return ""


async def _open_paper(
    exchange,
    state,
    cfg,
    signal: PaperShadowSignal,
    notify_fn=None,
) -> bool:
    pcfg = load_paper_shadow_config()
    if str(getattr(signal, "intent", "open") or "open") != "open":
        _record_paper_reject(
            state, signal, cfg=cfg,
            skip_reason=str(getattr(signal, "reject_reason", "") or "reject"),
            already_reserved=True,
        )
        return False
    reason = _should_reject_open(state, cfg, pcfg, signal)
    if reason:
        log.info("[%s] 影子纸仓跳过开仓: %s", signal.symbol, reason)
        if reason in PAPER_FILL_REJECT_REASONS:
            _record_paper_reject(state, signal, cfg=cfg, skip_reason=reason)
        return False

    lev = float(getattr(cfg, "leverage", 10) or 10)
    margin = float(pcfg.margin_usdt)
    amount, entry, fill_evidence = await _paper_fill(
        exchange, state, signal.symbol, margin, lev, signal.trigger_price,
    )
    if amount <= 0 or entry <= 0:
        log.warning("[%s] 影子纸仓虚拟成交失败", signal.symbol)
        _record_paper_reject(state, signal, cfg=cfg, skip_reason="fill_failed")
        return False
    executed_notional = float(
        fill_evidence.get("filled_notional_usdt") or amount * entry
    )
    margin = executed_notional / lev if lev > 0 else 0.0
    if margin <= 0:
        _record_paper_reject(state, signal, cfg=cfg, skip_reason="fill_failed")
        return False

    # 成交帧确定后立即冻结 T0。后续 ATR/P3 网络请求只能在冻结后补充，
    # 禁止把几秒后的帧伪装成成交时刻。
    micro_snap: dict = {}
    capture_started_ts_s = time.time()
    try:
        from core.paper_shadow_micro import build_paper_micro_snapshot
        micro_snap = build_paper_micro_snapshot(
            state, signal.symbol, entry_price=entry, atr_pct=None, cfg=cfg,
            ref_snap=getattr(signal, "gate_snapshot", None),
            book_snapshot=fill_evidence.get("book_snapshot"),
        )
    except Exception as exc:
        log.debug("[%s] 纸仓微观快照失败(忽略): %s", signal.symbol, exc)
        try:
            from core.paper_shadow_micro import _SNAPSHOT_SCHEMA as _schema
        except Exception:
            _schema = ""
        micro_snap = {"schema": _schema, "error": str(exc)}
    # 过门冻结值单独并入，且必须在 except 之外：采集或网络 enrich 失败时快照会被
    # 整体替换成 {schema,error}，而恰恰是这种异常样本最需要留下决策证据。
    # 冻结值本身与成交时刻读数不一致时只做标记，不静默覆盖。
    try:
        micro_snap = _apply_gate_snapshot(micro_snap, signal, state=state)
    except Exception as gate_exc:
        log.debug("[%s] 过门证据并入失败(忽略): %s", signal.symbol, gate_exc)

    capture_completed_ts_s = time.time()
    # 冻结完成后再取 ATR；只回填静态归一化，不重新读取微观、盘口或成交帧。
    atr_pct = await _calc_atr_pct(exchange, signal.symbol, cfg)
    try:
        from core.paper_shadow_micro import annotate_normalized
        micro_snap["atr_pct"] = float(atr_pct)
        annotate_normalized(micro_snap)
    except Exception:
        pass
    hs = float(cfg.effective_hard_stop(atr_pct))
    hard_stop = entry * (1.0 - hs)

    # T0 固定为纸仓虚拟成交请求时刻；持仓登记另存时间。
    opened_at = float(fill_evidence.get("fill_ts_s") or time.time())
    position_opened_ts_s = time.time()
    try:
        from core.paper_micro_v4 import open_event_id
        micro_open_event_id = open_event_id(signal.candidate_id)
    except Exception:
        micro_open_event_id = ""

    pos = PaperShadowPosition(
        symbol=signal.symbol,
        candidate_id=signal.candidate_id,
        entry_price=entry,
        amount=amount,
        margin_usdt=margin,
        leverage=lev,
        opened_at=opened_at,
        impact_score_A=signal.impact_score_A,
        b_final=signal.b_final,
        signal_strength_S=signal.signal_strength_S,
        stage_pre_left=signal.stage_pre_left,
        current_price=entry,
        peak_price=entry,
        trailing_atr_pct=atr_pct,
        hard_stop_price=hard_stop,
        discovery_source=signal.discovery_source,
        discovery_id=signal.discovery_id,
        micro_snapshot=dict(micro_snap) if isinstance(micro_snap, dict) else {},
        micro_followups={},
        micro_open_event_id=micro_open_event_id,
        entry_fill_ts_s=opened_at,
        entry_fill_source=str(fill_evidence.get("fill_source") or ""),
        entry_fill_model=str(fill_evidence.get("fill_model") or ""),
        entry_fill_fallback_used=bool(fill_evidence.get("fill_fallback_used")),
        entry_book_snapshot_id=str(fill_evidence.get("fill_book_snapshot_id") or ""),
        entry_book_observed_ts_s=float(
            fill_evidence.get("fill_observed_ts_s") or 0.0
        ),
    )
    state.paper_shadow_positions[signal.candidate_id] = pos
    # 与出场解耦的入场质量标签：起点用纸仓 entry，平仓后仍继续跟满窗口
    try:
        from core.paper_shadow_path import new_path_track
        if getattr(state, "paper_shadow_paths", None) is None:
            state.paper_shadow_paths = {}
        path_track = new_path_track(
            symbol=signal.symbol,
            candidate_id=signal.candidate_id,
            entry_price=entry,
            opened_at=pos.opened_at,
        )
        path_track.update({
            "discovery_id": signal.discovery_id,
            "atr_pct": float(atr_pct or 0.0),
            "micro_open_event_id": micro_open_event_id,
            "micro_followups_done": [],
        })
        state.paper_shadow_paths[signal.candidate_id] = path_track
    except Exception as exc:
        log.debug("[%s] 纸仓路径建轨失败(忽略): %s", signal.symbol, exc)
    if not hasattr(state, "paper_shadow_px_atr") or state.paper_shadow_px_atr is None:
        state.paper_shadow_px_atr = {}
    if not isinstance(getattr(state, "paper_shadow_px_atr_closed", None), set):
        state.paper_shadow_px_atr_closed = set()
    state.paper_shadow_px_atr[signal.candidate_id] = PaperPxAtrTrack(
        symbol=signal.symbol,
        candidate_id=signal.candidate_id,
        entry_price=entry,
        opened_at=pos.opened_at,
        margin_usdt=margin,
        leverage=lev,
        atr_pct=float(atr_pct or 0.0),
        activation_pct=float(getattr(cfg, "trailing_activation_pct", 0.02) or 0.02),
        hard_stop_pct=hs,
        impact_score_A=signal.impact_score_A,
        b_final=signal.b_final,
    )
    state.paper_shadow_opened_ids.add(signal.candidate_id)
    _persist_paper_state(state)
    save_opened_ids(state.paper_shadow_opened_ids)
    append_trade({
        "event": "open",
        "symbol": signal.symbol,
        "candidate_id": signal.candidate_id,
        "entry_price": entry,
        "amount": amount,
        "margin_usdt": margin,
        "leverage": lev,
        "impact_score_A": signal.impact_score_A,
        "b_final": signal.b_final,
        "signal_strength_S": signal.signal_strength_S,
        "stage_pre_left": signal.stage_pre_left,
        "hard_stop_price": hard_stop,
        "atr_pct": atr_pct,
        "discovery_source": signal.discovery_source,
        "discovery_id": signal.discovery_id,
        "micro_snapshot": micro_snap,
        "event_id": micro_open_event_id,
        "event_ts_s": opened_at,
        "gate_ts_s": float(
            (getattr(signal, "gate_snapshot", None) or {}).get("gate_ts")
            or getattr(signal, "created_at", 0.0) or opened_at
        ),
        "fill_ts_s": opened_at,
        "position_opened_ts_s": position_opened_ts_s,
        "book_observed_ts_s": fill_evidence.get("fill_observed_ts_s"),
        "fill_book_snapshot_id": fill_evidence.get("fill_book_snapshot_id"),
        "fill_source": fill_evidence.get("fill_source"),
        "fill_model": fill_evidence.get("fill_model"),
        "fill_fallback_used": fill_evidence.get("fill_fallback_used"),
        "entry_fill_source": str(getattr(pos, "entry_fill_source", "") or ""),
        "entry_fill_model": str(getattr(pos, "entry_fill_model", "") or ""),
        "entry_fill_fallback_used": int(bool(
            getattr(pos, "entry_fill_fallback_used", False)
        )),
        "entry_book_snapshot_id": str(
            getattr(pos, "entry_book_snapshot_id", "") or ""
        ),
        "capture_started_ts_s": capture_started_ts_s,
        "capture_completed_ts_s": capture_completed_ts_s,
        "scheduled_offset_s": 0.0,
        "actual_offset_s": 0.0,
    }, state=state, cfg=cfg)
    # 纸仓归属已经写入 paper_micro_events。禁止再调用
    # link_execution：同 candidate 可能同时有真钱成交，纸仓状态不得覆盖真实
    # entry_execution_status / entry_position_origin 数据合同。
    msg = (
        f"📝 影子纸仓开仓 {signal.symbol} @ {entry:.6f} | "
        f"A={signal.impact_score_A:.2f} B={signal.b_final:.3f} | "
        f"保证金 {margin:.2f}U ×{int(lev)}x"
    )
    log.info(msg)
    state.evt("📝", msg)
    if notify_fn:
        try:
            await notify_fn(msg)
        except Exception:
            pass
    return True


def _close_reason_check(pos: PaperShadowPosition, price: float, cfg, pcfg) -> str:
    if price <= 0 or pos.entry_price <= 0:
        return ""
    pnl = price / pos.entry_price - 1.0
    pos.current_price = price
    pos.unrealized_pnl_pct = pnl * 100.0
    pos.peak_price = max(pos.peak_price or pos.entry_price, price)

    hs = float(cfg.effective_hard_stop(pos.trailing_atr_pct or cfg.trailing_min_pct))
    if pnl <= -hs:
        return "hard_stop"
    if pos.hard_stop_price > 0 and price <= pos.hard_stop_price:
        return "hard_stop"

    # 微峰 TP（默认不限时；峰值 ≥ 交接线则交给斜率追踪）
    now = time.time()
    if should_micro_peak_close(
        cfg,
        opened_at=float(pos.opened_at or 0.0),
        now=now,
        entry_price=pos.entry_price,
        peak_price=pos.peak_price,
        current_price=price,
    ):
        return "micro_peak_tp"

    # trailing：微峰挡着时不跑；涨到交接线（或限时窗过完）后仍须先到激活浮盈
    atr = float(pos.trailing_atr_pct or getattr(cfg, "trailing_min_pct", 0.03) or 0.03)
    peak_pnl = pos.peak_price / pos.entry_price - 1.0 if pos.entry_price > 0 else 0.0
    if r45_trailing_deferred(
        cfg,
        opened_at=float(pos.opened_at or 0.0),
        now=now,
        peak_pnl=peak_pnl,
    ):
        pass
    else:
        if (
            not pos.trailing_active
            and (
                micro_peak_handed_to_trail(cfg, peak_pnl=peak_pnl)
                or r45_trailing_should_activate(cfg, pnl=pnl)
            )
        ):
            pos.trailing_active = True
        did_partial = False
        if pos.trailing_active:
            pos.trailing_stop_price = compute_r45_trailing_stop(
                cfg,
                entry_price=pos.entry_price,
                peak_price=pos.peak_price,
                current_stop=pos.trailing_stop_price,
                atr_pct=atr,
            )
            if should_auto_partial_close(
                cfg,
                entry_price=pos.entry_price,
                peak_price=pos.peak_price,
                current_price=price,
                already_done=bool(pos.partial_close_done),
            ):
                pos.amount = float(pos.amount) * 0.5
                pos.margin_usdt = float(pos.margin_usdt) * 0.5
                pos.partial_close_done = True
                did_partial = True
                log.info(
                    "[%s] paper_shadow 自动半仓 | 剩余数量=%.6f 保证金=%.4f",
                    pos.symbol, pos.amount, pos.margin_usdt,
                )
            if (not did_partial) and price <= pos.trailing_stop_price:
                return "trailing_stop"

    if should_stale_partial_close(
        cfg,
        opened_at=float(pos.opened_at or 0.0),
        now=now,
        peak_pnl=peak_pnl,
        already_done=bool(pos.partial_close_done),
    ):
        pos.amount = float(pos.amount) * 0.5
        pos.margin_usdt = float(pos.margin_usdt) * 0.5
        pos.partial_close_done = True
        log.info(
            "[%s] paper_shadow 超时减半 | 剩余数量=%.6f 保证金=%.4f peak=%.2f%%",
            pos.symbol, pos.amount, pos.margin_usdt, peak_pnl * 100.0,
        )

    max_hold = float(pcfg.max_hold_seconds or 0.0)
    if max_hold > 0 and (time.time() - float(pos.opened_at)) >= max_hold:
        return "max_hold"
    return ""


def px_atr_step(track: PaperPxAtrTrack, price: float, *, now: float, cfg) -> str:
    """过窗后才接手。命中返回原因，不改纸仓正仓。"""
    if r45_trailing_deferred(
        cfg,
        opened_at=float(track.opened_at or 0.0),
        now=float(now),
        peak_pnl=0.0,
    ):
        return ""
    if float(track.entry_price or 0) <= 0 or float(price or 0) <= 0:
        return ""
    ret = float(price) / float(track.entry_price) - 1.0
    hs = float(track.hard_stop_pct or 0.0)
    if hs > 0 and ret <= -hs:
        return "hard_stop"
    active, stop, hit = ratchet_px_atr_trail(
        current_return=ret,
        atr_pct=float(track.atr_pct or 0.0),
        activation_pct=float(track.activation_pct or 0.02),
        active=bool(track.active),
        stop_return=track.stop_return,
    )
    track.active = active
    track.stop_return = stop
    if hit:
        return "px_atr_trail"
    return ""


def _local_mark_for_path(state, symbol: str) -> Optional[float]:
    """路径跟踪专用的多源本地取价，一律不走网络。

    纸仓平掉后该币可能退订，成交流会断；再退到引擎当前价和日线收盘，
    仍取不到就让这次采样落空，由轨道的 late 标记如实暴露缺口。
    """
    px = _mark_price_from_state(state, symbol)
    if px and px > 0:
        return px
    es = (getattr(state, "engine_states", None) or {}).get(symbol)
    cur = getattr(es, "current_price", None) if es is not None else None
    try:
        if cur and float(cur) > 0:
            return float(cur)
    except (TypeError, ValueError):
        pass
    coin = (getattr(state, "history_data", None) or {}).get(symbol)
    ohlcv = getattr(coin, "ohlcv", None) if coin is not None else None
    if isinstance(ohlcv, (list, tuple)) and ohlcv:
        try:
            close = float(ohlcv[-1][4])
            if close > 0:
                return close
        except (TypeError, ValueError, IndexError):
            pass
    return None


def _capture_path_micro_followups(
    state, track: dict, *, mark: float, now: float, cfg=None,
) -> list[int]:
    """跟拍依附独立路径轨道，纸仓提前平仓后仍完成 T+30/T+60。"""
    from core.paper_micro_v4 import flatten_snapshot
    from core.paper_shadow_micro import build_paper_micro_snapshot, due_micro_followup_offsets

    done = {
        str(int(value)): True
        for value in (track.get("micro_followups_done") or [])
        if str(value).strip()
    }
    due = due_micro_followup_offsets(
        float(track.get("opened_at") or 0.0), now, done,
    )
    wrote: list[int] = []
    cid = str(track.get("candidate_id") or "")
    positions = getattr(state, "paper_shadow_positions", None) or {}
    pos = positions.get(cid)
    ref = (
        getattr(pos, "micro_snapshot", None)
        if pos is not None else micro_snapshot_for_candidate(
            cid, store=getattr(state, "research_store", None),
        )
    )
    ref_flat = flatten_snapshot(ref if isinstance(ref, dict) else {})
    for offset in due:
        started = time.time()
        try:
            snap = build_paper_micro_snapshot(
                state,
                str(track.get("symbol") or ""),
                entry_price=float(track.get("entry_price") or 0.0),
                kind=f"followup_{int(offset)}s",
                offset_s=float(offset),
                atr_pct=float(track.get("atr_pct") or 0.0) or None,
                mark_price=float(mark or 0.0) or None,
                cfg=cfg,
                ref_snap=ref_flat,
            )
            if pos is not None:
                _record_micro_followup(
                    state, pos, int(offset), snap, cfg=cfg,
                    capture_started_ts_s=started,
                )
                event_id = "ok"
            else:
                event_id = append_trade({
                    "event": "micro_followup",
                    "symbol": track.get("symbol"),
                    "candidate_id": cid,
                    "discovery_id": track.get("discovery_id"),
                    "entry_price": track.get("entry_price"),
                    "offset_s": int(offset),
                    "mark_price": snap.get("mark_price"),
                    "micro_snapshot": snap,
                    "open_event_id": track.get("micro_open_event_id"),
                    "event_ts_s": started,
                    "capture_started_ts_s": started,
                    "capture_completed_ts_s": time.time(),
                    "scheduled_offset_s": float(offset),
                    "actual_offset_s": max(
                        0.0, started - float(track.get("opened_at") or started),
                    ),
                }, state=state, cfg=cfg)
            if event_id:
                done[str(int(offset))] = True
                wrote.append(int(offset))
        except Exception as exc:
            log.debug("[%s] 路径微观跟拍失败(忽略) T+%ss: %s", track.get("symbol"), offset, exc)
    track["micro_followups_done"] = sorted(int(key) for key in done)
    return wrote


def poll_paper_paths(state, *, now: float, cfg=None) -> list[str]:
    """推进所有活跃路径轨道；跟满窗口的写出并摘掉。返回已完成的 candidate_id。

    只读本地价：路径跟踪不值得为它增加 REST 压力，取不到就跳过这次采样，
    采样断档由轨道自己的 late 标记如实暴露，不补假值。
    """
    from core.paper_shadow_path import path_track_to_snapshot, update_path_track

    paths = getattr(state, "paper_shadow_paths", None)
    if not isinstance(paths, dict) or not paths:
        return []
    finished: list[str] = []
    for cid, track in list(paths.items()):
        try:
            px = _local_mark_for_path(state, str(track.get("symbol") or ""))
            followup_mark = float(
                px or track.get("last_mark") or track.get("entry_price") or 0.0
            )
            # 没有新价格时仍按真实到点拍完整微观；价格路径本身继续如实留断档。
            if followup_mark > 0:
                _capture_path_micro_followups(
                    state, track, mark=followup_mark, now=now, cfg=cfg,
                )
            if px and px > 0:
                update_path_track(track, mark=px, now=now)
            if not track.get("done"):
                continue
            snap = path_track_to_snapshot(track)
            captured_ts_s = time.time()
            append_trade({
                "event": "path_complete",
                "symbol": track.get("symbol"),
                "candidate_id": cid,
                "entry_price": track.get("entry_price"),
                "open_event_id": track.get("micro_open_event_id"),
                "micro_snapshot": snap,
                "event_ts_s": captured_ts_s,
                "capture_started_ts_s": captured_ts_s,
                "capture_completed_ts_s": captured_ts_s,
                "scheduled_offset_s": 3600.0,
                "actual_offset_s": max(
                    0.0, captured_ts_s - float(track.get("opened_at") or captured_ts_s),
                ),
            }, state=state, cfg=cfg)
            paths.pop(cid, None)
            finished.append(cid)
        except Exception as exc:
            log.debug("[%s] 纸仓路径推进失败(忽略): %s", track.get("symbol"), exc)
    return finished


def _persist_paper_state(state) -> None:
    save_positions(
        getattr(state, "paper_shadow_positions", None) or {},
        getattr(state, "paper_shadow_px_atr", None) or {},
        px_atr_closed=getattr(state, "paper_shadow_px_atr_closed", None),
    )
    try:
        from core.paper_shadow_path import save_paths
        save_paths(getattr(state, "paper_shadow_paths", None) or {})
    except Exception:
        pass


def _persist_paper_paths_if_due(state, now: float, *, interval_s: float = 5.0) -> None:
    paths = getattr(state, "paper_shadow_paths", None)
    if not isinstance(paths, dict) or not paths:
        return
    last = float(getattr(state, "paper_shadow_paths_persisted_ts_s", 0.0) or 0.0)
    if now - last < interval_s:
        return
    try:
        from core.paper_shadow_path import save_paths
        save_paths(paths)
        state.paper_shadow_paths_persisted_ts_s = float(now)
    except Exception:
        pass


async def _close_paper(
    state,
    pos: PaperShadowPosition,
    exit_price: float,
    reason: str,
    notify_fn=None,
    cfg=None,
) -> None:
    trigger_price = float(exit_price or 0.0)
    exit_price, fill_evidence = _paper_exit_fill(
        state, pos.symbol, amount=float(pos.amount or 0.0),
        fallback_price=trigger_price,
    )
    pnl = exit_price / pos.entry_price - 1.0 if pos.entry_price > 0 else 0.0
    # 用开仓时保证金；杠杆放大名义盈亏到保证金维度
    pnl_usdt = float(pos.margin_usdt) * float(pos.leverage or 1.0) * pnl
    fee_rate = float(getattr(cfg, "taker_fee_rate", 0.0005) or 0.0005)
    fees_usdt = float(pos.amount or 0.0) * (
        float(pos.entry_price or 0.0) + float(exit_price or 0.0)
    ) * fee_rate
    net_pnl_usdt = pnl_usdt - fees_usdt
    notional = float(pos.margin_usdt) * float(pos.leverage or 1.0)
    net_pnl_return_ratio = (
        net_pnl_usdt / notional if notional > 0 else None
    )
    hold_s = time.time() - float(pos.opened_at)
    exit_snap: dict = {}
    capture_started_ts_s = time.time()
    try:
        from core.paper_shadow_micro import build_paper_micro_snapshot
        exit_snap = build_paper_micro_snapshot(
            state,
            pos.symbol,
            entry_price=float(pos.entry_price or 0.0),
            kind="exit",
            offset_s=float(hold_s),
            atr_pct=float(pos.trailing_atr_pct or 0.0) or None,
            mark_price=float(exit_price or 0.0) or None,
            cfg=cfg,
            ref_snap=pos.micro_snapshot if isinstance(pos.micro_snapshot, dict) else None,
            book_snapshot=fill_evidence.get("book_snapshot"),
        )
        if not isinstance(exit_snap, dict):
            exit_snap = {}
    except Exception as exc:
        log.debug("[%s] 纸仓出场微观快照失败(忽略): %s", pos.symbol, exc)
        exit_snap = {}
    capture_completed_ts_s = time.time()
    exit_event_ts_s = capture_started_ts_s
    open_id = str(getattr(pos, "micro_open_event_id", "") or "")
    if not open_id:
        try:
            from core.paper_micro_v4 import open_event_id
            open_id = open_event_id(pos.candidate_id)
        except Exception:
            open_id = ""
    append_trade({
        "event": "close",
        "symbol": pos.symbol,
        "candidate_id": pos.candidate_id,
        "entry_price": pos.entry_price,
        "exit_price": exit_price,
        "amount": pos.amount,
        "margin_usdt": pos.margin_usdt,
        "leverage": pos.leverage,
        "pnl_pct": pnl * 100.0,  # 展示百分数；正式分析列见 pnl_return_ratio。
        "pnl_return_ratio": pnl,  # 小数，与真钱 realized_return_ratio 同口径
        "pnl_usdt": pnl_usdt,
        "gross_pnl_return_ratio": pnl,
        "net_pnl_return_ratio": net_pnl_return_ratio,
        "net_pnl_usdt": net_pnl_usdt,
        "fees_usdt": fees_usdt,
        "cost_model": "atomic_depth_plus_taker_fee_v1",
        "exit_trigger_price": trigger_price,
        "reason": reason,
        "hold_seconds": hold_s,
        "impact_score_A": pos.impact_score_A,
        "b_final": pos.b_final,
        "signal_strength_S": pos.signal_strength_S,
        "peak_price": pos.peak_price,
        "discovery_source": pos.discovery_source,
        "discovery_id": pos.discovery_id,
        "micro_exit_snapshot": dict(exit_snap),
        "atr_pct": float(pos.trailing_atr_pct or 0.0) or None,
        "open_event_id": open_id,
        "event_ts_s": exit_event_ts_s,
        "fill_ts_s": fill_evidence.get("fill_ts_s"),
        "position_opened_ts_s": float(pos.opened_at or 0.0) or None,
        "book_observed_ts_s": fill_evidence.get("fill_observed_ts_s"),
        "fill_book_snapshot_id": fill_evidence.get("fill_book_snapshot_id"),
        "fill_source": fill_evidence.get("fill_source"),
        "fill_model": fill_evidence.get("fill_model"),
        "fill_fallback_used": fill_evidence.get("fill_fallback_used"),
        "entry_fill_source": str(getattr(pos, "entry_fill_source", "") or ""),
        "entry_fill_model": str(getattr(pos, "entry_fill_model", "") or ""),
        "entry_fill_fallback_used": int(bool(
            getattr(pos, "entry_fill_fallback_used", False)
        )),
        "entry_book_snapshot_id": str(
            getattr(pos, "entry_book_snapshot_id", "") or ""
        ),
        "capture_started_ts_s": capture_started_ts_s,
        "capture_completed_ts_s": capture_completed_ts_s,
        # exit 没有计划跟拍点；稳定身份固定为 0，真实持仓时长单独记 actual。
        "scheduled_offset_s": 0.0,
        "actual_offset_s": hold_s,
    }, state=state, cfg=cfg)
    state.paper_shadow_positions.pop(pos.candidate_id, None)
    cool = getattr(state, "paper_shadow_symbol_cooldown", None)
    if cool is None:
        state.paper_shadow_symbol_cooldown = {}
        cool = state.paper_shadow_symbol_cooldown
    cool[pos.symbol] = time.time()
    _persist_paper_state(state)
    # 不把纸仓平仓写进 candidates.fill_price / execution_method：
    # 同 cid 真钱成交价会被纸仓止损价盖掉。纸仓账在 v4 事件表。
    msg = (
        f"📝 影子纸仓平仓 {pos.symbol} | {reason} | "
        f"PnL {pnl*100:+.2f}% ({pnl_usdt:+.3f}U) | 持仓 {hold_s/60:.1f}m"
    )
    log.info(msg)
    state.evt("📝", msg)
    if notify_fn:
        try:
            await notify_fn(msg)
        except Exception:
            pass


def _close_px_atr_track(state, track: PaperPxAtrTrack, exit_price: float, reason: str, cfg=None) -> None:
    cid = str(track.candidate_id or "")
    closed = getattr(state, "paper_shadow_px_atr_closed", None)
    if not isinstance(closed, set):
        closed = set()
        state.paper_shadow_px_atr_closed = closed
    tracks = getattr(state, "paper_shadow_px_atr", None)
    if cid and cid in closed:
        if isinstance(tracks, dict):
            tracks.pop(cid, None)
        try:
            _persist_paper_state(state)
        except Exception:
            pass
        return
    entry = float(track.entry_price or 0.0)
    trigger_price = float(exit_price or 0.0)
    notional = float(track.margin_usdt) * float(track.leverage or 1.0)
    amount = notional / entry if entry > 0 else 0.0
    exit_price, fill_evidence = _paper_exit_fill(
        state, track.symbol, amount=amount, fallback_price=trigger_price,
    )
    pnl = exit_price / entry - 1.0 if entry > 0 else 0.0
    pnl_usdt = float(track.margin_usdt) * float(track.leverage or 1.0) * pnl
    fee_rate = float(getattr(cfg, "taker_fee_rate", 0.0005) or 0.0005)
    fees_usdt = amount * (entry + float(exit_price or 0.0)) * fee_rate
    net_pnl_usdt = pnl_usdt - fees_usdt
    net_pnl_return_ratio = net_pnl_usdt / notional if notional > 0 else None
    hold_s = time.time() - float(track.opened_at)
    captured_ts_s = time.time()
    append_trade({
        "event": "close_px_atr",
        "symbol": track.symbol,
        "candidate_id": track.candidate_id,
        "entry_price": track.entry_price,
        "exit_price": exit_price,
        "margin_usdt": track.margin_usdt,
        "leverage": track.leverage,
        "pnl_pct": pnl * 100.0,
        "pnl_return_ratio": pnl,
        "pnl_usdt": pnl_usdt,
        "gross_pnl_return_ratio": pnl,
        "net_pnl_return_ratio": net_pnl_return_ratio,
        "net_pnl_usdt": net_pnl_usdt,
        "fees_usdt": fees_usdt,
        "cost_model": "atomic_depth_plus_taker_fee_v1",
        "exit_trigger_price": trigger_price,
        "fill_ts_s": fill_evidence.get("fill_ts_s"),
        "book_observed_ts_s": fill_evidence.get("fill_observed_ts_s"),
        "fill_book_snapshot_id": fill_evidence.get("fill_book_snapshot_id"),
        "fill_source": fill_evidence.get("fill_source"),
        "fill_model": fill_evidence.get("fill_model"),
        "fill_fallback_used": fill_evidence.get("fill_fallback_used"),
        "reason": reason,
        "hold_seconds": hold_s,
        "impact_score_A": track.impact_score_A,
        "b_final": track.b_final,
        "px_atr_stop_return": track.stop_return,
        "event_ts_s": captured_ts_s,
        "capture_started_ts_s": captured_ts_s,
        "capture_completed_ts_s": captured_ts_s,
        "scheduled_offset_s": 0.0,
        "actual_offset_s": hold_s,
    }, state=state, cfg=cfg)
    if cid:
        closed.add(cid)
    if isinstance(tracks, dict):
        tracks.pop(cid, None)
    try:
        _persist_paper_state(state)
    except Exception:
        pass
    log.info(
        "[%s] 📝 纸仓 pxATR 平仓 | %s | PnL %+.2f%% | 持仓 %.1fm",
        track.symbol, reason, pnl * 100.0, hold_s / 60.0,
    )


async def _poll_px_atr_track(exchange, state, cfg, track: PaperPxAtrTrack, mark: float) -> None:
    now = time.time()
    reason = px_atr_step(track, mark, now=now, cfg=cfg)
    if reason:
        _close_px_atr_track(state, track, mark, reason, cfg=cfg)


def _record_micro_followup(
    state,
    pos: PaperShadowPosition,
    offset_s: int,
    snap: dict,
    cfg=None,
    *,
    capture_started_ts_s: float | None = None,
) -> None:
    """写 T+Ns 跟拍。不改仓、不触发平仓。"""
    if not isinstance(pos.micro_followups, dict):
        pos.micro_followups = {}
    key = str(int(offset_s))
    pos.micro_followups[key] = dict(snap) if isinstance(snap, dict) else {}
    started = float(capture_started_ts_s or time.time())
    completed = time.time()
    actual = max(0.0, started - float(pos.opened_at or started))
    append_trade({
        "event": "micro_followup",
        "symbol": pos.symbol,
        "candidate_id": pos.candidate_id,
        "entry_price": pos.entry_price,
        "offset_s": int(offset_s),
        "mark_price": snap.get("mark_price") if isinstance(snap, dict) else None,
        "micro_snapshot": snap,
        "open_event_id": str(getattr(pos, "micro_open_event_id", "") or ""),
        "event_ts_s": started,
        "capture_started_ts_s": started,
        "capture_completed_ts_s": completed,
        "scheduled_offset_s": float(offset_s),
        "actual_offset_s": actual,
    }, state=state, cfg=cfg)


def _ensure_legacy_bridges(state, cfg=None) -> int:
    """只桥接切换时仍在途的纸仓，不导入旧 JSONL 历史。"""
    store = getattr(state, "research_store", None)
    if store is None or not hasattr(store, "paper_micro_event_exists"):
        return 0
    bridged = 0
    paths = getattr(state, "paper_shadow_paths", None) or {}
    cutover = None
    try:
        cutover = float(store.paper_micro_cutover_ts_s())
    except Exception:
        cutover = time.time()
    for cid, pos in (getattr(state, "paper_shadow_positions", None) or {}).items():
        current_epoch_event = None
        find_epoch = getattr(store, "paper_micro_event_for_epoch", None)
        if callable(find_epoch):
            current_epoch_event = find_epoch(
                str(cid), event_kinds=("open", "legacy_bridge"),
                collection_started_ts_s=float(cutover),
            )
        if current_epoch_event:
            pos.micro_open_event_id = current_epoch_event
            if cid in paths:
                paths[cid]["micro_open_event_id"] = current_epoch_event
            continue
        from core.paper_micro_v4 import paper_event_id
        bridge = paper_event_id(
            str(cid), "legacy_bridge", 0.0, variant=f"{float(cutover):.3f}",
        )
        captured = time.time()
        event_id = append_trade({
            "event": "legacy_bridge",
            "event_id": bridge,
            "candidate_id": str(cid),
            "discovery_id": str(getattr(pos, "discovery_id", "") or ""),
            "symbol": str(getattr(pos, "symbol", "") or ""),
            "entry_price": float(getattr(pos, "entry_price", 0.0) or 0.0),
            "impact_score_A": float(getattr(pos, "impact_score_A", 0.0) or 0.0),
            "b_final": float(getattr(pos, "b_final", 0.0) or 0.0),
            "signal_strength_S": float(getattr(pos, "signal_strength_S", 0.0) or 0.0),
            "micro_snapshot": dict(getattr(pos, "micro_snapshot", None) or {}),
            "legacy_partial": 1,
            "event_ts_s": float(getattr(pos, "opened_at", 0.0) or captured),
            "capture_started_ts_s": captured,
            "capture_completed_ts_s": captured,
            "scheduled_offset_s": 0.0,
            "actual_offset_s": 0.0,
        }, state=state, cfg=cfg)
        if event_id:
            pos.micro_open_event_id = bridge
            if cid in paths:
                paths[cid]["micro_open_event_id"] = bridge
            bridged += 1
    return bridged


async def paper_shadow_loop(exchange, state, cfg, notify_fn=None) -> None:
    """纸仓关着时仍跑真钱跟拍；开着才消费虚拟开平。永不下真单。"""
    pcfg0 = load_paper_shadow_config()
    if not pcfg0.enabled:
        log.info("纸仓虚拟账已关（PAPER_SHADOW_ABS_ENABLED=false），只跑真钱微观跟拍")
        state.paper_shadow_positions = {}
        state.paper_shadow_px_atr = {}
        state.paper_shadow_px_atr_closed = set()
        state.paper_shadow_paths = {}
        state.paper_shadow_opened_ids = set()
        state.paper_shadow_rejected_ids = set()
    else:
        # 恢复磁盘持仓。pxATR 已平过的候选不得因正仓还在而复活一条新轨。
        restored, restored_px = load_paper_shadow_disk()
        closed_px = load_px_atr_closed_ids()
        state.paper_shadow_px_atr_closed = set(closed_px)
        restored_px = reattach_px_atr_tracks(
            restored, restored_px, closed_ids=closed_px, cfg=cfg,
        )
        state.paper_shadow_positions = restored
        state.paper_shadow_px_atr = restored_px
        try:
            from core.paper_shadow_path import load_paths
            state.paper_shadow_paths = load_paths()
            if state.paper_shadow_paths:
                log.info("paper_shadow 恢复 %d 条路径轨道", len(state.paper_shadow_paths))
        except Exception as exc:
            log.debug("纸仓路径恢复失败(忽略): %s", exc)
            state.paper_shadow_paths = {}
        state.paper_shadow_opened_ids = load_opened_ids() | set(restored.keys())
        state.paper_shadow_rejected_ids = load_rejected_ids()
        if not hasattr(state, "paper_shadow_symbol_cooldown"):
            state.paper_shadow_symbol_cooldown = {}
        if restored:
            log.info("paper_shadow 恢复 %d 个模拟仓", len(restored))
        if restored_px:
            log.info("paper_shadow 恢复 %d 条 pxATR 旁路", len(restored_px))
        bridged = _ensure_legacy_bridges(state, cfg)
        if bridged:
            log.info("paper_shadow v4 桥接 %d 个切换前在途模拟仓", bridged)
        try:
            _persist_paper_state(state)
        except Exception:
            pass
    if not hasattr(state, "paper_shadow_symbol_cooldown"):
        state.paper_shadow_symbol_cooldown = {}
    try:
        from core.live_micro import restore_live_paths
        restore_live_paths(state)
        from core.path_archive import archive_inactive_paths
        from core.live_micro import _PATH_FILE, _persist_live_paths
        archived = await archive_inactive_paths(
            state, os.path.join(os.path.dirname(_PATH_FILE), 'live_path_archive'))
        if archived:
            _persist_live_paths(state)
            log.info('已归档 %s 条交易所确认空仓的历史研究路径，不补造退出标签', len(archived))
    except Exception as exc:
        state.research_path_archival = dict(state='error', last_error=type(exc).__name__)
        log.warning('历史研究路径恢复/归档失败，保留源文件: %s', type(exc).__name__)

    last_archive_check = time.time()
    q = state.paper_shadow_queue
    while True:
        pcfg = load_paper_shadow_config()
        # 入队消费（短超时，便于穿插风控）
        try:
            signal = await asyncio.wait_for(q.get(), timeout=pcfg.poll_interval_s)
        except asyncio.TimeoutError:
            signal = None
        except Exception:
            signal = None

        if signal is not None and pcfg.enabled:
            try:
                if str(getattr(signal, "intent", "open") or "open") == "reject":
                    _record_paper_reject(state, signal, cfg=cfg, already_reserved=True)
                else:
                    await _open_paper(exchange, state, cfg, signal, notify_fn)
            except Exception as exc:
                log.exception("paper_shadow 开仓异常: %s", exc)
        if pcfg.enabled:
            try:
                _drain_paper_rejects(state, cfg)
            except Exception:
                pass

        # 风控轮询：正仓峰值回撤 + 过窗 pxATR 旁路
        positions = state.paper_shadow_positions or {}
        tracks = getattr(state, "paper_shadow_px_atr", None)
        if tracks is None:
            state.paper_shadow_px_atr = {}
            tracks = state.paper_shadow_px_atr
        now = time.time()
        try:
            from core.live_micro import persist_live_paths_if_due, poll_live_paths
            if now - last_archive_check >= 60:
                last_archive_check = now
                from core.path_archive import archive_inactive_paths
                from core.live_micro import _PATH_FILE, _persist_live_paths
                archived = await archive_inactive_paths(
                    state, os.path.join(os.path.dirname(_PATH_FILE), 'live_path_archive'), now=now)
                if archived:
                    _persist_live_paths(state)
                    log.info('已归档 %s 条确认空仓的历史研究路径', len(archived))
            if poll_live_paths(state, now=now, cfg=cfg):
                persist_live_paths_if_due(state, now, interval_s=0.0)
            else:
                persist_live_paths_if_due(state, now)
        except Exception as exc:
            log.debug("真钱微观路径轮询异常(忽略): %s", exc)
        try:
            from core.left_near_miss import poll_paths, restore_paths
            if not getattr(state, "_left_near_miss_restored", False):
                state._left_near_miss_restored = True
                restore_paths(state)
            poll_paths(state, now=now)
        except Exception as exc:
            log.debug("差一点档轨迹轮询异常(忽略): %s", exc)
        if not pcfg.enabled:
            continue
        closed_px = getattr(state, "paper_shadow_px_atr_closed", None)
        if not isinstance(closed_px, set):
            closed_px = set()
            state.paper_shadow_px_atr_closed = closed_px
        # 路径跟踪独立于持仓：纸仓平掉后仍要跟满窗口
        paths = getattr(state, "paper_shadow_paths", None) or {}
        if paths:
            try:
                if poll_paper_paths(state, now=now, cfg=cfg):
                    _persist_paper_state(state)
                _persist_paper_paths_if_due(state, now)
            except Exception as exc:
                log.debug("paper_shadow 路径轮询异常(忽略): %s", exc)
        if not positions and not tracks:
            continue
        pcfg = load_paper_shadow_config()
        for cid, pos in list(positions.items()):
            try:
                mark = await _resolve_mark(
                    exchange, state, pos.symbol, pos.current_price or pos.entry_price,
                )
                peak_pnl = (
                    float(pos.peak_price) / float(pos.entry_price) - 1.0
                    if float(pos.entry_price or 0) > 0 else 0.0
                )
                in_win = r45_trailing_deferred(
                    cfg,
                    opened_at=float(pos.opened_at or 0.0),
                    now=now,
                    peak_pnl=peak_pnl,
                )
                reason = _close_reason_check(pos, mark, cfg, pcfg)
                if reason:
                    if in_win:
                        tracks.pop(cid, None)
                    await _close_paper(state, pos, mark, reason, notify_fn, cfg=cfg)
                tr = tracks.get(cid)
                if tr is not None and cid in closed_px:
                    tracks.pop(cid, None)
                    tr = None
                if tr is not None and not in_win:
                    await _poll_px_atr_track(exchange, state, cfg, tr, mark)
            except Exception as exc:
                log.debug("[%s] paper_shadow 风控跳过: %s", pos.symbol, exc)
        for cid, tr in list(tracks.items()):
            if cid in (state.paper_shadow_positions or {}):
                continue
            if cid in closed_px:
                tracks.pop(cid, None)
                continue
            try:
                if r45_trailing_deferred(
                    cfg,
                    opened_at=float(tr.opened_at or 0.0),
                    now=now,
                    peak_pnl=0.0,
                ):
                    continue
                mark = await _resolve_mark(
                    exchange, state, tr.symbol, tr.entry_price,
                )
                await _poll_px_atr_track(exchange, state, cfg, tr, mark)
            except Exception as exc:
                log.debug("[%s] paper_shadow pxATR 跳过: %s", tr.symbol, exc)
        try:
            _persist_paper_state(state)
        except Exception:
            pass
