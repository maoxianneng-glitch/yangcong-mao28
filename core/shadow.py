"""
研究度量（R45 research / shadow measurement）—— 纯度量，不涉及任何交易/模拟成交。

命名说明：本模块的 shadow / shadow.db 指「R45 研究候选与前向收益度量」，
不是已移除的 `v_reversal_shadow` 策略。文件名与历史 API 路径（/api/shadow）保留兼容。
策略命名对照见 `core/naming.py`。

目的：在决策点（信号发射）把"每一个到达发射阶段的候选"连同拒因/软门标记/分项评分/
上下文记录到 SQLite，再由一个物理隔离、滞后的打标协程盖上前向收益（1m/5m/15m/30m/1h）
与最大浮盈 MFE / 最大浮亏 MAE（含到达时间与先到方向）。

用途：量出每个软门 / 每个评分分项"拦对没、拦过头没"，作为评分改造和 BTC 门收紧/放松的燃料。

设计要点（对齐讨论结论）：
  - 单一起点价：所有候选统一用"发射瞬间的成交价"(signal_px) 作为前向收益起点。
  - 只记信号质量、不掺手续费/滑点/成交价。
  - MFE/MAE 同时记 time-to 与"先到方向"(first_extreme)，反转策略下这决定该指标有没有用。
  - 物理隔离：实时决策路径只调用 record()；打标只在独立协程里往后补列，绝不回读影响决策。
  - episode 级采样：record() 在 _emit_signal（受同币冷却限制）调用，天然不会每 tick 灌爆。
  - 前向价来源：优先使用引擎逐笔成交价，出监控池后回退全场 miniTicker，标注来源精度。
"""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from copy import deepcopy
import hashlib
import json
import os
import queue
import shutil
import sqlite3
import threading
import time
import uuid
import zlib
from types import SimpleNamespace
from typing import Optional

from core.naming import normalize_strategy_id
from core.r45_exit import (
    compute_r45_trailing_stop,
    micro_peak_handed_to_trail,
    r45_trailing_deferred,
    r45_trailing_should_activate,
    should_micro_peak_close,
)
from core.trading_caliber import TRADING_CFG_SCHEMA
from services.logger import get_logger

log = get_logger("research")

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_DATA_DIR = os.path.join(_PROJECT_ROOT, "data")
_DB_PATH = os.path.join(_DATA_DIR, "shadow.db")

# 前向收益时间尺度（秒）→ 列名
# 注：10s/30s 为暴力V/接底短尺度新增（信息全在前30~60s）。必须保持整体按 horizon 升序，
# 且 _MAX_HORIZON 取最大档（1h）——新增短档只能插在前面，不能改动末档。
_HORIZONS: tuple[tuple[int, str, str], ...] = (
    (10,   "ret_10s", "forward_return_10s_ratio"),
    (30,   "ret_30s", "forward_return_30s_ratio"),
    (60,   "ret_1m",  "forward_return_1m_ratio"),
    (300,  "ret_5m",  "forward_return_5m_ratio"),
    (900,  "ret_15m", "forward_return_15m_ratio"),
    (1800, "ret_30m", "forward_return_30m_ratio"),
    (3600, "ret_1h",  "forward_return_1h_ratio"),
)
_MAX_HORIZON = max(secs for secs, _, _ in _HORIZONS)  # 取最大档（1h），不受插入顺序影响
_STAMP_INTERVAL = 5   # 打标协程扫描间隔（秒）；也是 MFE/MAE 采样粒度。5s 以支撑 10s/30s 短档
_LABEL_MAX_LATENESS_S = 30


def _horizon_lateness_tol(secs: int) -> float:
    """按 horizon 定迟到容忍：短档要精确（10s→5s、30s→15s），长档沿用 30s 上限。"""
    return min(_LABEL_MAX_LATENESS_S, max(3.0, secs * 0.5))
_RESEARCH_SCHEMA_VERSION = "research_v4"
_PATH_THRESHOLD_RATIO = 0.01

# 影子出场模拟适用的策略（纯影子记账，不下单）。默认值与 core/config.py 一致，
# 通过 .env 热调（引擎周期性 load_dotenv override 会更新 os.environ）。
_R45_RADAR_STRATEGY_IDS = frozenset({"r45", "radar"})
# 研究影子主档 live：调用 r45_exit.py（硬止 + 微峰 + 6% 后斜率追踪），不是 OMS 成交。
_R45_EXIT_PRIMARY = "live"
_SHADOW_EXIT_JSON_VERSION = 5
_R45_EXIT_LEGACY_PRIMARY = ("w30_atr", "w30_hs", "w60_atr", "w60_hs")
# 旁路对照：旧纸仓「现价×(1−ATR) 只上移」，不改 primary=live。
_R45_EXIT_PX_ATR = "trail_px_atr"
_R45_EXIT_STICKY = "sticky_arm"
_R45_EXIT_STICKY_FLOOR = "sticky_fee_floor_full"
_R45_EXIT_PARTIAL = "micro_partial_50"
_R45_EXIT_GRADED = "graded_peak_protection"


def _shadow_exit_cost_roundtrip() -> float:
    """双边成本：优先 SHADOW_EXIT_COST_ROUNDTRIP，兼容旧键 V_SHADOW_COST_ROUNDTRIP。"""
    for key in ("SHADOW_EXIT_COST_ROUNDTRIP", "V_SHADOW_COST_ROUNDTRIP"):
        raw = os.getenv(key)
        if raw is None or not str(raw).strip():
            continue
        try:
            return float(raw)
        except (TypeError, ValueError):
            continue
    return 0.003


def _r45_exit_micro_params() -> tuple[float, float, float, float]:
    """(微峰激活, 微峰回撤, 固定硬止损%, 双边成本)。"""
    def _f(key: str, default: float) -> float:
        try:
            return float(os.getenv(key, str(default)))
        except (TypeError, ValueError):
            return default
    peak = _f("MICRO_PEAK_TP_MIN_PEAK_PCT", 0.015)
    dd = _f("MICRO_PEAK_TP_DRAWDOWN_PCT", 0.018)
    hard_stop = _f("HARD_STOP_PCT", 0.03)
    return peak, dd, hard_stop, _shadow_exit_cost_roundtrip()


def _micro_peak_window_s() -> float:
    """与实盘 MICRO_PEAK_TP_WINDOW_MIN 对齐（秒）。0=不限时。"""
    try:
        minutes = float(os.getenv("MICRO_PEAK_TP_WINDOW_MIN", "0"))
    except (TypeError, ValueError):
        minutes = 0.0
    if minutes <= 0:
        return 0.0
    return minutes * 60.0


def _micro_peak_handoff_pct() -> float:
    try:
        v = float(os.getenv("MICRO_PEAK_TRAIL_HANDOFF_PCT", "0.06"))
    except (TypeError, ValueError):
        v = 0.06
    return v if v > 0 else 0.0


def _in_micro_peak_window(age: float, window_s: float) -> bool:
    if float(window_s) <= 0:
        return True
    return float(age) <= float(window_s)


def _env_float(key: str, default: float) -> float:
    try:
        return float(os.getenv(key, str(default)))
    except (TypeError, ValueError):
        return float(default)


def _r45_fn_sim_cfg():
    """函数试算用的 r45_exit 配置；半仓故意关掉，不进候选明细主档。"""
    peak, dd, _, _ = _r45_exit_micro_params()
    return SimpleNamespace(
        micro_peak_tp_enabled=True,
        micro_peak_tp_window_min=_env_float("MICRO_PEAK_TP_WINDOW_MIN", 0.0),
        micro_peak_tp_min_peak_pct=peak,
        micro_peak_tp_drawdown_pct=dd,
        micro_peak_trail_handoff_pct=_micro_peak_handoff_pct(),
        trailing_activation_pct=_env_float("TRAILING_ACTIVATION_PCT", 0.02),
        trailing_min_pct=_env_float("TRAILING_MIN_PCT", 0.03),
        trailing_max_pct=_env_float("TRAILING_MAX_PCT", 0.20),
        profit_trail_atr_cap=_env_float("PROFIT_TRAIL_ATR_CAP", 0.06),
        profit_trail_at_100_pct=_env_float("PROFIT_TRAIL_AT_100_PCT", 0.16),
        profit_lock_pct=_env_float("PROFIT_LOCK_PCT", 0.10),
        profit_lock_keep=_env_float("PROFIT_LOCK_KEEP", 0.50),
        auto_partial_enabled=False,
    )


def _step_r45_fn_live(
    variant: dict,
    *,
    ret: float,
    age: float,
    now: float,
    cost: float,
    hard_stop: float,
    atr_pct: float,
    cfg,
) -> bool:
    """按 r45_exit 推进一步。返回是否本步新出场。不用 timeout 收口。"""
    if variant.get("exit_reason") is not None:
        return False
    peak = max(float(variant.get("peak_return") or 0.0), float(ret))
    variant["peak_return"] = peak
    variant["kind"] = "r45_fn"
    entry = 1.0
    current = entry * (1.0 + float(ret))
    peak_px = entry * (1.0 + peak)
    opened_at = float(now) - float(age)
    reason: Optional[str] = None
    if ret <= -float(hard_stop):
        reason = "stop"
    elif should_micro_peak_close(
        cfg,
        opened_at=opened_at,
        now=float(now),
        entry_price=entry,
        peak_price=peak_px,
        current_price=current,
    ):
        reason = "tp"
    elif r45_trailing_deferred(
        cfg, opened_at=opened_at, now=float(now), peak_pnl=peak,
    ):
        pass
    else:
        trailing_active = bool(variant.get("trailing_active"))
        if not trailing_active and (
            micro_peak_handed_to_trail(cfg, peak_pnl=peak)
            or r45_trailing_should_activate(cfg, pnl=float(ret))
        ):
            trailing_active = True
        variant["trailing_active"] = trailing_active
        if trailing_active:
            stop_px = compute_r45_trailing_stop(
                cfg,
                entry_price=entry,
                peak_price=peak_px,
                current_stop=float(variant.get("trailing_stop_price") or 0.0),
                atr_pct=float(atr_pct or 0.0),
            )
            variant["trailing_stop_price"] = stop_px
            if current <= stop_px:
                reason = "trailing_stop"
    if reason is None:
        return False
    variant["exit_return"] = float(ret) - float(cost)
    variant["exit_reason"] = reason
    variant["exit_ts_s"] = now
    return True


def _r45_exit_variant_specs(
    trailing_atr_pct: Optional[float],
) -> list[tuple[str, float, float, float, float]]:
    """仅一档 live：(名称, 激活, 回撤, 微峰窗秒, 硬止损%)。有 ATR 快照则用动态硬止损。"""
    peak, dd, fixed_hs, _ = _r45_exit_micro_params()
    window_s = _micro_peak_window_s()
    hard_stop = fixed_hs
    if trailing_atr_pct is not None and trailing_atr_pct > 0:
        try:
            from core.config import Config
            hard_stop = Config().effective_hard_stop(trailing_atr_pct)
        except Exception:
            hard_stop = fixed_hs
    return [("live", peak, dd, window_s, hard_stop)]


def _trail_px_atr_pct(trailing_atr_pct: Optional[float]) -> float:
    """追踪 ATR：优先仓上快照，否则 TRAILING_MIN_PCT。"""
    if trailing_atr_pct is not None and trailing_atr_pct > 0:
        return float(trailing_atr_pct)
    try:
        return float(os.getenv("TRAILING_MIN_PCT", "0.03"))
    except (TypeError, ValueError):
        return 0.03


def _trail_px_atr_activation() -> float:
    try:
        return float(os.getenv("TRAILING_ACTIVATION_PCT", "0.02"))
    except (TypeError, ValueError):
        return 0.02


def ratchet_px_atr_trail(
    *,
    current_return: float,
    atr_pct: float,
    activation_pct: float,
    active: bool,
    stop_return: float | None,
) -> tuple[bool, float | None, bool]:
    """现价×(1−ATR) 只上移（旧纸仓追踪）。研究旁路专用，不进实盘 executor。

    提议止损收益 = (1+ret)×(1−atr)−1，只抬不降；ret 跌到止损则 hit。
    未激活且 ret < activation_pct 时保持原状。
    """
    atr = max(0.0, float(atr_pct or 0.0))
    ret = float(current_return)
    if not active:
        if ret < float(activation_pct):
            return False, None, False
        stop = (1.0 + ret) * (1.0 - atr) - 1.0
        return True, stop, ret <= stop
    proposed = (1.0 + ret) * (1.0 - atr) - 1.0
    cur = float(stop_return) if stop_return is not None else proposed
    stop = proposed if proposed > cur else cur
    return True, stop, ret <= stop


def resolve_r45_exit_primary(state: Optional[dict]) -> str:
    """读侧主档：live → 旧多档回退。"""
    if not isinstance(state, dict):
        return _R45_EXIT_PRIMARY
    variants = state.get("variants")
    if not isinstance(variants, dict):
        return _R45_EXIT_PRIMARY
    preferred = str(state.get("primary") or _R45_EXIT_PRIMARY)
    if preferred in variants:
        return preferred
    if _R45_EXIT_PRIMARY in variants:
        return _R45_EXIT_PRIMARY
    for name in _R45_EXIT_LEGACY_PRIMARY:
        if name in variants:
            return name
    return _R45_EXIT_PRIMARY


def _parse_metrics_json(raw) -> dict:
    if isinstance(raw, dict):
        return raw
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except (TypeError, json.JSONDecodeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


_MIN_RESEARCH_FREE_DISK_BYTES = 5 * 1024 * 1024 * 1024


# 信号/执行决策路径指纹（不含 shadow/dashboard/研究哈希本体，避免改口径算法刷 code_version）
_CODE_FINGERPRINT_FILES: tuple[str, ...] = (
    "main.py",
    "core/entry_opt_contract.py",
    "core/entry_opt_evidence.py",
    "core/entry_opt_policy.py",
    "core/entry_opt_router.py",
    "core/entry_opt_live.py",
    "core/entry_opt_quotes.py",
    "core/entry_opt_depth.py",
    "core/entry_opt_store.py",
    "core/entry_opt_audit.py",
    "core/entry_opt_diagnostics.py",
    "core/trade_amplitude.py",
    "core/path_writer.py",
    "core/memory_maintenance.py",
    "services/bot.py",
    "services/query_tasks.py",
    "core/config.py",
    "core/scanner.py",
    "core/radar_fourth.py",
    "core/radar_fourth_live.py",
    "core/engine.py",
    "core/anchor_sim.py",
    "core/entry_quality.py",
    "core/executor.py",
    "core/r45_exit.py",
    "core/confirm_gates.py",
    "core/continuation_risk.py",
    "core/micro_flow_gates.py",
    "core/live_abs_cfg.py",
    "core/shadow_abs.py",
    "core/delist_guard.py",
    "core/pool_observation.py",
    "core/pool_crowd.py",
    "core/atr.py",
    "core/microstructure.py",
    "core/models.py",
    "core/state.py",
    "core/reentry_stack.py",
    "core/reentry_drop_gate.py",
    "core/data_eligibility.py",
    "core/market_guard.py",
    "core/market_regime.py",
    "core/oi.py",
    "core/oms.py",
)


def _source_fingerprint() -> str:
    """标记当前实际加载的信号/执行代码，避免同配置跨代码版本混样本。"""
    explicit = os.getenv("APP_CODE_VERSION", "").strip()
    if explicit:
        return explicit[:40]
    digest = hashlib.sha1()
    for rel_path in _CODE_FINGERPRINT_FILES:
        path = os.path.join(_PROJECT_ROOT, rel_path)
        try:
            with open(path, "rb") as source_file:
                digest.update(rel_path.encode())
                digest.update(source_file.read())
        except OSError:
            digest.update(f"missing:{rel_path}".encode())
    return digest.hexdigest()[:12]


_CODE_VERSION = _source_fingerprint()


def current_code_version() -> str:
    """当前进程加载的信号/执行代码指纹（或 APP_CODE_VERSION）。"""
    return _CODE_VERSION

_MICROSTRUCTURE_BASE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("symbol", "TEXT NOT NULL"),
    ("discovery_id", "TEXT"),
    ("candidate_id", "TEXT"),
    ("pool_source", "TEXT"),
    ("pool_membership", "TEXT NOT NULL"),
    ("engine_stage", "TEXT"),
    ("frame_reason", "TEXT NOT NULL"),
    ("frame_end_ts_ms", "INTEGER NOT NULL"),
    ("recorded_ts_s", "REAL NOT NULL"),
    ("valid_windows_json", "TEXT NOT NULL"),
    ("input_valid", "INTEGER NOT NULL"),
    ("invalid_reason", "TEXT"),
    ("subscription_age_s", "REAL"),
    ("last_event_age_ms", "INTEGER"),
    ("max_gap_ms", "INTEGER"),
    ("feature_version", "TEXT NOT NULL"),
    ("sell_pressure_fading_60s_vs_300s_ratio", "REAL"),
)
_MICROSTRUCTURE_WINDOW_COLUMNS: tuple[tuple[str, str], ...] = tuple(
    (name, typ)
    for suffix in ("1s", "5s", "60s", "300s")
    for name, typ in (
        (f"price_change_{suffix}_ratio", "REAL"),
        (f"high_price_{suffix}", "REAL"),
        (f"low_price_{suffix}", "REAL"),
        (f"aggressive_buy_notional_{suffix}_usdt", "REAL"),
        (f"aggressive_sell_notional_{suffix}_usdt", "REAL"),
        (f"aggressive_buy_{suffix}_ratio", "REAL"),
        (f"cvd_notional_{suffix}_usdt", "REAL"),
        (f"aggressive_flow_imbalance_{suffix}_ratio", "REAL"),
        (f"trade_count_{suffix}", "INTEGER"),
        (f"event_coverage_{suffix}_ms", "INTEGER"),
    )
)
# v2: 逐笔分布（大单 vs 碎单）+ 亚秒 snapback
_MICROSTRUCTURE_EXT_COLUMNS: tuple[tuple[str, str], ...] = (
    ("sell_trade_count_5s", "INTEGER"),
    ("buy_trade_count_5s", "INTEGER"),
    ("sell_max_notional_5s_usdt", "REAL"),
    ("sell_top5_share_5s", "REAL"),
    ("sell_trade_count_60s", "INTEGER"),
    ("buy_trade_count_60s", "INTEGER"),
    ("sell_max_notional_60s_usdt", "REAL"),
    ("sell_top5_share_60s", "REAL"),
    ("reclaim_3s_ratio", "REAL"),
    ("buy_max_notional_5s_usdt", "REAL"),
    ("buy_top5_share_5s", "REAL"),
    ("buy_max_notional_60s_usdt", "REAL"),
    ("buy_top5_share_60s", "REAL"),
)
# P3: 帧质量分档 + 陷阱快照 + 特征指纹（盘口 L2 不进高频主表）
_MICROSTRUCTURE_P3_COLUMNS: tuple[tuple[str, str], ...] = (
    ("eligibility_tier", "TEXT"),
    ("trap_effort_buy_ratio", "REAL"),
    ("trap_result_move", "REAL"),
    ("trap_hit", "INTEGER"),
    ("feature_snapshot_json", "TEXT"),
    ("order_book_imbalance_top5_ratio", "REAL"),
)
_MICROSTRUCTURE_FRAME_COLUMNS = tuple(
    name for name, _ in (
        _MICROSTRUCTURE_BASE_COLUMNS
        + _MICROSTRUCTURE_WINDOW_COLUMNS
        + _MICROSTRUCTURE_EXT_COLUMNS
        + _MICROSTRUCTURE_P3_COLUMNS
    )
)


def new_candidate_id(strategy: str, symbol: str) -> str:
    """生成可跨 radar/engine/executor/OMS 传递的短 episode id。"""
    base = symbol.split("/", 1)[0].lower()[:8]
    return f"{strategy[:5].lower()}_{base}_{uuid.uuid4().hex[:16]}"[:36]


def new_discovery_id(source: str, symbol: str) -> str:
    """一次入池/急跌发现的稳定 ID；可关联其后多个 R45 candidate episode。"""
    base = symbol.split("/", 1)[0].lower()[:8]
    source_key = "warm" if source.startswith("warmup") else "crash"
    return f"disc_{source_key}_{base}_{uuid.uuid4().hex[:12]}"[:36]


def config_hash(cfg, strategy: str = "r45") -> str:
    """按策略交易口径白名单哈希（schema=trading_cfg_v1）。

    只纳入该策略开仓/拒因/仓位/出场相关字段；运维、实验室、他策略参数不进哈希。
    旧全量口径样本仍保留原 hash，勿与新口径混并下结论。
    """
    from core.trading_caliber import trading_config_hash

    return trading_config_hash(cfg, strategy)


class ResearchStore:
    """研究度量的 SQLite 落盘（WAL）。单 asyncio 事件循环内使用，写操作极短。"""

    def __init__(self, db_path: str = _DB_PATH, *, buffered_writes: bool = False,
                 write_queue_max: int = 5000) -> None:
        os.makedirs(_DATA_DIR, exist_ok=True)
        self.db_path = db_path
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA busy_timeout=3000")
        # 单连接被主事件循环(record) 与打标线程(stamp_once via to_thread) 共用，
        # check_same_thread=False 允许跨线程但不保证并发安全 → 用锁串行化所有读写。
        self._lock = threading.Lock()
        self._buffered_writes = bool(buffered_writes)
        self._write_queue_max = max(100, min(200_000, int(write_queue_max)))
        self._write_queue: queue.Queue = queue.Queue(maxsize=self._write_queue_max)
        # Serializes admission, pending patch ownership and health counters;
        # never held during SQLite writes. Queue's own mutex protects resizing.
        self._writer_state_lock = threading.Lock()
        self._pending_abs: dict[str, dict] = {}
        self._pending_funnel: set[tuple] = set()
        self._recent_funnel: OrderedDict = OrderedDict()
        self._writer_submitted = 0
        self._writer_coalesced = 0
        self._writer_deduplicated = 0
        self._writer_thread: Optional[threading.Thread] = None
        self._writer_stop = threading.Event()
        self._writer_enqueued = 0
        self._writer_completed = 0
        self._writer_dropped = 0
        self._writer_failures = 0
        self._writer_last_error = ""
        self._emergency_write_pause_reason = ""
        self._last_disk_guard_ts_s = 0.0
        self._shadow_db_bytes = 0
        self._shadow_db_soft_cap_hit = False
        self._shadow_db_warn_hit = False
        self._init_schema()
        if self._buffered_writes:
            self._writer_thread = threading.Thread(
                target=self._writer_loop, name="research-writer", daemon=True,
            )
            self._writer_thread.start()

    @staticmethod
    def _funnel_write_key(method_name: str, kwargs: dict) -> Optional[tuple]:
        if method_name != "record_funnel_event":
            return None
        # Match SQLite UNIQUE exactly; NULL values are not equal in that index.
        key = tuple(kwargs.get(k) for k in ("candidate_id", "stage", "decision", "reason"))
        return key if all(value is not None for value in key) else None

    @staticmethod
    def _merge_abs_patch(pending: dict, incoming: dict) -> None:
        """Compose UPDATEs, not snapshots: None means keep the earlier field.

        Only shadow_abs/shadow_abs_b have one-level nested merge semantics.
        A scalar followed by a dict must reset the DB's previous nested value.
        Availability blobs reset some columns but leave optional numbers intact.
        """
        for name, value in incoming.items():
            if name in ("stage_prob_status", "shadow_score_model"):
                # Unlike optional columns, these always write (including defaults).
                pending[name] = value
            elif name == "stage_pre_left":
                if not pending.get(name) and value is not None:
                    pending[name] = value
            elif name in ("a_availability", "b_availability"):
                if isinstance(value, dict) and value:
                    previous = pending.get(name) or {}
                    optional = (("reachable_max",) if name == "a_availability"
                                else ("avail", "missing_weight_ratio"))
                    value = dict(value)
                    for field in optional:
                        if value.get(field) is None and previous.get(field) is not None:
                            value[field] = previous[field]
                    pending[name] = value
            elif name == "merge_metrics":
                if not isinstance(value, dict) or not value:
                    continue
                previous = pending.get(name)
                merged = dict(previous) if isinstance(previous, dict) else {}
                resets = set(pending.get("_replace_metric_keys", ()))
                for key, part in value.items():
                    if key in ("shadow_abs", "shadow_abs_b"):
                        if not isinstance(part, dict):
                            resets.add(key)
                        elif isinstance(merged.get(key), dict):
                            part = {**merged[key], **part}
                        elif key in merged:
                            resets.add(key)
                    merged[key] = part
                pending[name] = merged
                pending["_replace_metric_keys"] = tuple(sorted(resets))
            elif name != "_replace_metric_keys" and value is not None:
                pending[name] = value

    def _buffer_write(self, method_name: str, kwargs: dict) -> bool:
        """Nonblocking admission; recursive method calls in writer still bypass it."""
        if not self._buffered_writes or threading.current_thread() is self._writer_thread:
            return False
        self._refresh_emergency_disk_guard()
        dropped = 0
        with self._writer_state_lock:
            self._writer_submitted += 1
            if self._emergency_write_pause_reason:
                self._writer_dropped += 1
                self._writer_last_error = self._emergency_write_pause_reason
                return True
            funnel_key = self._funnel_write_key(method_name, kwargs)
            if funnel_key is not None and (
                funnel_key in self._pending_funnel or funnel_key in self._recent_funnel
            ):
                self._writer_deduplicated += 1
                return True
            if method_name == "update_shadow_abs":
                # Producer-owned nested dicts may change immediately after return.
                kwargs = deepcopy(kwargs)
                candidate_id = kwargs["candidate_id"]
                pending = self._pending_abs.get(candidate_id)
                if pending is not None:
                    self._merge_abs_patch(pending, kwargs)
                    self._writer_coalesced += 1
                    return True
            try:
                self._write_queue.put_nowait((method_name, kwargs))
            except queue.Full:
                self._writer_dropped += 1
                dropped = self._writer_dropped
            else:
                self._writer_enqueued += 1
                if method_name == "update_shadow_abs":
                    self._pending_abs[candidate_id] = kwargs
                else:
                    # An accepted immutable event / candidate creation / final
                    # record is an ordering barrier. Never move later state over it.
                    self._pending_abs.clear()
                if funnel_key is not None:
                    # Failed admission must remain retryable.
                    self._pending_funnel.add(funnel_key)
        if dropped and (dropped == 1 or dropped % 100 == 0):
            log.error(
                "研究写队列已满，丢弃旁路记录 dropped=%s（不影响交易）", dropped,
            )
        return True

    def _writer_loop(self) -> None:
        write_queue = self._write_queue
        while not self._writer_stop.is_set() or not write_queue.empty():
            try:
                item = write_queue.get(timeout=0.2)
            except queue.Empty:
                continue
            if item is None:
                write_queue.task_done()
                break
            method_name, kwargs = item
            with self._writer_state_lock:
                if method_name == "update_shadow_abs":
                    candidate_id = kwargs["candidate_id"]
                    if self._pending_abs.get(candidate_id) is kwargs:
                        del self._pending_abs[candidate_id]
                funnel_key = self._funnel_write_key(method_name, kwargs)
            succeeded = False
            try:
                if self._emergency_write_pause_reason:
                    with self._writer_state_lock:
                        self._writer_dropped += 1
                        self._writer_last_error = self._emergency_write_pause_reason
                    continue
                getattr(self, method_name)(**kwargs)
                with self._writer_state_lock:
                    self._writer_completed += 1
                succeeded = True
            except Exception as exc:
                with self._writer_state_lock:
                    self._writer_failures += 1
                    self._writer_last_error = f"{method_name}:{exc}"
                log.warning("研究异步写入失败 method=%s: %s", method_name, exc)
            finally:
                if funnel_key is not None:
                    with self._writer_state_lock:
                        self._pending_funnel.discard(funnel_key)
                        if succeeded:
                            self._recent_funnel[funnel_key] = None
                            while len(self._recent_funnel) > self._write_queue_max:
                                self._recent_funnel.popitem(last=False)
                write_queue.task_done()

    def resize_write_queue(self, new_max: int) -> bool:
        """Resize in place; shrinking drains the existing backlog without eviction."""
        target = max(100, min(200_000, int(new_max)))
        with self._writer_state_lock:
            with self._write_queue.mutex:
                old_max = self._write_queue.maxsize
                if target == old_max:
                    return False
                self._write_queue.maxsize = target
                self._write_queue_max = target
                self._write_queue.not_full.notify_all()
            while len(self._recent_funnel) > target:
                self._recent_funnel.popitem(last=False)
        log.info("研究写队列容量已调整: %s → %s（保留全部已接收任务）", old_max, target)
        return True

    def health(self) -> dict:
        with self._writer_state_lock:
            return {
                "buffered_writes": self._buffered_writes,
                "queue_depth": self._write_queue.qsize(),
                "queue_capacity": self._write_queue.maxsize,
                # submitted counts producer calls; enqueued/completed count tasks,
                # not SQL rows. dropped includes rejected calls and paused tasks.
                "submitted": self._writer_submitted,
                "enqueued": self._writer_enqueued,
                "coalesced": self._writer_coalesced,
                "deduplicated": self._writer_deduplicated,
                "completed": self._writer_completed,
                "dropped": self._writer_dropped,
                "write_failures": self._writer_failures,
                "writer_alive": bool(self._writer_thread and self._writer_thread.is_alive()),
                "pending_abs_patches": len(self._pending_abs),
                "pending_funnel_keys": len(self._pending_funnel),
                "recent_funnel_keys": len(self._recent_funnel),
                "last_error": self._writer_last_error,
                "emergency_write_paused": bool(self._emergency_write_pause_reason),
                "emergency_pause_reason": self._emergency_write_pause_reason,
                "shadow_db_bytes": int(getattr(self, "_shadow_db_bytes", 0) or 0),
                "shadow_db_soft_cap_hit": bool(getattr(self, "_shadow_db_soft_cap_hit", False)),
                "shadow_db_warn_hit": bool(getattr(self, "_shadow_db_warn_hit", False)),
            }

    def set_emergency_write_pause(self, reason: str = "") -> None:
        """磁盘保护只暂停研究写入；永远不影响 OMS 或交易路径。"""
        self._emergency_write_pause_reason = str(reason or "")

    def _refresh_emergency_disk_guard(self) -> None:
        now_s = time.time()
        if now_s - self._last_disk_guard_ts_s < 60.0:
            return
        self._last_disk_guard_ts_s = now_s
        try:
            free_bytes = shutil.disk_usage(os.path.dirname(self.db_path) or ".").free
            if free_bytes < _MIN_RESEARCH_FREE_DISK_BYTES:
                self._emergency_write_pause_reason = "disk_free_below_5gib"
            elif self._emergency_write_pause_reason == "disk_free_below_5gib":
                self._emergency_write_pause_reason = ""
        except OSError:
            # 无法读取磁盘余量时不改变现状，不让研究保护反向卡交易。
            pass
        # SHADOW_DUAL 软顶：仅标记，供微观 periodic / 预选账本旁路读取；不挡交易。
        try:
            from core.shadow_dual_cfg import load_shadow_dual_config
            dual = load_shadow_dual_config()
            size = os.path.getsize(self.db_path) if os.path.exists(self.db_path) else 0
            soft = int(dual.db_soft_cap_gb * (1024 ** 3))
            warn = int(dual.db_warn_gb * (1024 ** 3))
            self._shadow_db_bytes = size
            self._shadow_db_soft_cap_hit = size >= soft
            self._shadow_db_warn_hit = size >= warn
            if self._shadow_db_soft_cap_hit and not self._emergency_write_pause_reason:
                # 不把整库写入打停（事件帧仍要）；微观 periodic 自行读 soft_cap_hit
                pass
        except Exception:
            self._shadow_db_bytes = getattr(self, "_shadow_db_bytes", 0)
            self._shadow_db_soft_cap_hit = False
            self._shadow_db_warn_hit = False

    def database_usage(self) -> dict[str, int]:
        """返回 SQLite 物理分配与逻辑使用量；删除后的空闲页可被复用。"""
        with self._lock:
            page_size = int(self._conn.execute("PRAGMA page_size").fetchone()[0])
            page_count = int(self._conn.execute("PRAGMA page_count").fetchone()[0])
            freelist_count = int(self._conn.execute("PRAGMA freelist_count").fetchone()[0])
        allocated = max(0, page_count * page_size)
        logical = max(0, (page_count - freelist_count) * page_size)
        return {
            "allocated_bytes": allocated,
            "logical_used_bytes": logical,
            "reusable_bytes": max(0, freelist_count * page_size),
        }

    def checkpoint_wal(self) -> None:
        """被动 checkpoint，不 VACUUM、不重建运行库。"""
        with self._lock:
            self._conn.execute("PRAGMA wal_checkpoint(PASSIVE)")

    def _raise_in_writer(self, exc: Exception) -> None:
        """让 writer 能统计真实失败；同步调用仍保持 fail-open。"""
        if threading.current_thread() is self._writer_thread:
            raise exc

    def _init_schema(self) -> None:
        from core.paper_micro_v4 import COLLECTION_CONTRACT_VERSION

        # 纸仓微观只认当前采集合同。合同变化时直接重建三张旁路表，旧事件/秒桶/
        # episode 不做列迁移、不做跨版本兼容；在途纸仓由启动后的 legacy_bridge
        # 重新建立当前纪元关联。
        meta_exists = self._conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' "
            "AND name='paper_micro_meta'"
        ).fetchone() is not None
        current_contract = ""
        if meta_exists:
            version_row = self._conn.execute(
                "SELECT value_json FROM paper_micro_meta "
                "WHERE key='collection_contract_version'"
            ).fetchone()
            try:
                current_contract = (
                    str(json.loads(version_row[0])) if version_row else ""
                )
            except (TypeError, ValueError, json.JSONDecodeError):
                current_contract = ""
        paper_contract_reset = current_contract != COLLECTION_CONTRACT_VERSION
        if paper_contract_reset:
            self._conn.executescript(
                """
                DROP TABLE IF EXISTS paper_micro_events;
                DROP TABLE IF EXISTS paper_micro_bars_1s;
                DROP TABLE IF EXISTS paper_micro_episodes;
                """
            )
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS candidates (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                created_ts    REAL,
                symbol        TEXT,
                strategy      TEXT,
                direction     TEXT,
                decision      TEXT,
                reject_reason TEXT,
                regime_flags  TEXT,
                entry_type    TEXT,
                -- v4_total / v4_components：历史物理列，列名冻结不改（存量样本仍按旧列读）。
                -- 真钱评分已换 A/B，业务层传正式名。
                v4_total      REAL,
                v4_components TEXT,
                drop_24h      REAL,
                vol_spike     REAL,
                buy_ratio     REAL,
                crash_depth   REAL,
                signal_px     REAL,
                position_mult REAL,
                config_hash   TEXT,
                config_hash_schema TEXT,
                btc_regime    TEXT,
                ret_10s       REAL,
                ret_30s       REAL,
                ret_1m        REAL,
                ret_5m        REAL,
                ret_15m       REAL,
                ret_30m       REAL,
                ret_1h        REAL,
                mfe           REAL,
                mae           REAL,
                t_mfe         REAL,
                t_mae         REAL,
                first_extreme TEXT,
                px_source     TEXT,
                last_px       REAL,
                last_stamp_ts REAL,
                done          INTEGER DEFAULT 0
            )
            """
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_candidates_open ON candidates(done, created_ts)"
        )
        # 向前迁移：保留旧库数据；研究/执行字段均允许 NULL。
        existing = {
            row[1] for row in self._conn.execute("PRAGMA table_info(candidates)").fetchall()
        }
        additions = {
            "candidate_id": "TEXT",
            "order_intent_id": "TEXT",
            "execution_status": "TEXT",
            "fill_price": "REAL",
            "fee_usdt": "REAL",
            "slippage_bps": "REAL",
            "exit_reason": "TEXT",
            "realized_pnl": "REAL",
            "created_ts_s": "REAL",
            "strategy_id": "TEXT",
            "setup_type": "TEXT",
            "score_model": "TEXT",
            # base_v4_score / final_v5_score / base_v4_components / v5_components /
            # v5_evaluated：历史物理列，列名冻结不改。现网写入走正式名
            # impact_score_A / signal_strength_S / a_components / abs_evaluated，
            # 由 record() 开头统一映射到这些列。
            "base_v4_score": "REAL",
            "final_v5_score": "REAL",
            "crash_severity_score": "REAL",
            "base_v4_components": "TEXT",
            "v5_components": "TEXT",
            "metrics_json": "TEXT",
            "drawdown_24h_ratio": "REAL",
            "volume_rate_multiple": "REAL",
            "aggressive_buy_ratio": "REAL",
            "left_leg_drawdown_ratio": "REAL",
            "signal_price": "REAL",
            "size_multiplier": "REAL",
            "ret_10s": "REAL",
            "ret_30s": "REAL",
            "forward_return_10s_ratio": "REAL",
            "forward_return_30s_ratio": "REAL",
            "forward_return_1m_ratio": "REAL",
            "forward_return_5m_ratio": "REAL",
            "forward_return_15m_ratio": "REAL",
            "forward_return_30m_ratio": "REAL",
            "forward_return_1h_ratio": "REAL",
            "max_favorable_excursion_ratio": "REAL",
            "max_adverse_excursion_ratio": "REAL",
            "time_to_mfe_s": "REAL",
            "time_to_mae_s": "REAL",
            "price_source": "TEXT",
            "last_price": "REAL",
            "last_stamp_ts_s": "REAL",
            "realized_pnl_usdt": "REAL",
            "signal_emitted_ts_s": "REAL",
            "order_submitted_ts_s": "REAL",
            "filled_ts_s": "REAL",
            "position_opened_ts_s": "REAL",
            "closed_ts_s": "REAL",
            "exit_price": "REAL",
            "realized_return_ratio": "REAL",
            "execution_method": "TEXT",
            "position_origin": "TEXT",
            # P0 执行数据合同：入场/出场物理分列。旧字段继续镜像入场，
            # 但出场事件不得再覆盖旧 fill_price / execution_method。
            "entry_order_intent_id": "TEXT",
            "entry_execution_status": "TEXT",
            "entry_fill_price": "REAL",
            "entry_fee_usdt": "REAL",
            "entry_slippage_bps": "REAL",
            "entry_execution_method": "TEXT",
            "entry_position_origin": "TEXT",
            "entry_first_submitted_ts_s": "REAL",
            "entry_last_submitted_ts_s": "REAL",
            "entry_fill_observed_ts_s": "REAL",
            "entry_exchange_fill_ts_s": "REAL",
            "entry_position_opened_ts_s": "REAL",
            "exit_order_intent_id": "TEXT",
            "exit_execution_status": "TEXT",
            "exit_fill_price": "REAL",
            "exit_fee_usdt": "REAL",
            "exit_slippage_bps": "REAL",
            "exit_execution_method": "TEXT",
            "exit_order_submitted_ts_s": "REAL",
            "exit_fill_observed_ts_s": "REAL",
            "exit_exchange_fill_ts_s": "REAL",
            "execution_timing_json": "TEXT",
            "portfolio_risk_action": "TEXT",
            "portfolio_risk_json": "TEXT",
            "data_eligibility_json": "TEXT",
            "discovery_id": "TEXT",
            "discovery_source": "TEXT",
            "pool_entered_ts_s": "REAL",
            "engine_started_ts_s": "REAL",
            "first_trade_coverage_s": "REAL",
            "pool_residence_duration_s": "REAL",
            "warmup_rank": "INTEGER",
            "crash_rank": "INTEGER",
            "was_in_actual_watchlist": "INTEGER",
            "was_in_shadow_elastic_watchlist": "INTEGER",
            "code_version": "TEXT",
            "config_hash_schema": "TEXT",
            "research_schema_version": "TEXT",
            "observed_ts_s": "REAL",
            "label_quality_json": "TEXT",
            "v5_evaluated": "INTEGER DEFAULT 0",
            "time_to_favorable_threshold_s": "REAL",
            "time_to_adverse_threshold_s": "REAL",
            "first_threshold_cross": "TEXT",
            # 影子出场模拟（微峰止盈+硬止损，净收益已扣成本；R45/雷达用）
            "shadow_exit_return": "REAL",
            "shadow_exit_reason": "TEXT",
            "shadow_exit_ts_s": "REAL",
            "shadow_peak_return": "REAL",
            "shadow_exit_variants_json": "TEXT",
            # P2 影子 A/B/S（D1 单行双列；真钱门禁止读这些列）
            "stage_pre_left": "TEXT",
            "stage_post_left": "TEXT",
            "stage_prob_status": "TEXT",
            "impact_score_A": "REAL",
            "impact_A_components": "TEXT",
            "b_core": "REAL",
            "b_components": "TEXT",
            "trap_hit": "INTEGER",
            "trap_mult": "REAL",
            "regime_mult": "REAL",
            "b_final": "REAL",
            "signal_strength_S": "REAL",
            "shadow_score_model": "TEXT",
            # 分项可用性：impact_A_components / b_components 里的 0.0 分不出
            # 「真算出 0」和「没数据记 0」，不存这些就无法还原一个分是几项撑起来的
            "a_input_present": "TEXT",
            "a_missing_inputs": "TEXT",
            "a_reachable_max": "REAL",
            "b_avail_denom": "REAL",
            "b_input_present": "TEXT",
            "b_zeroed_in_denom": "TEXT",
            "b_missing_weight_ratio": "REAL",
            "b_absorb_mode": "TEXT",
            "b_book_src": "TEXT",
            "b_oi_src": "TEXT",
        }
        for name, typ in additions.items():
            if name not in existing:
                self._conn.execute(f"ALTER TABLE candidates ADD COLUMN {name} {typ}")
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_candidates_open_created_ts_s "
            "ON candidates(done, created_ts_s)"
        )
        self._conn.execute(
            "CREATE TABLE IF NOT EXISTS research_schema_migrations("
            "name TEXT PRIMARY KEY,applied_ts_s REAL NOT NULL)"
        )
        migration_name = "canonical_candidate_backfill_v4"
        migrated = self._conn.execute(
            "SELECT 1 FROM research_schema_migrations WHERE name=?", (migration_name,)
        ).fetchone()
        # 旧库安全回填：只复制同单位、同语义字段，且每个迁移只执行一次。
        if not migrated:
            self._conn.executescript(
                """
            UPDATE candidates SET
                created_ts_s=COALESCE(created_ts_s,created_ts),
                strategy_id=COALESCE(NULLIF(strategy_id,''),
                    CASE WHEN lower(strategy)='yc4' THEN 'r45' ELSE lower(strategy) END),
                setup_type=COALESCE(NULLIF(setup_type,''),entry_type),
                score_model=COALESCE(NULLIF(score_model,''),
                    CASE WHEN lower(strategy) IN ('r45','yc4') THEN 'r45_v5'
                         WHEN lower(strategy)='radar' THEN 'radar_v1'
                         ELSE lower(strategy) END),
                final_v5_score=CASE WHEN lower(strategy) IN ('r45','yc4')
                    THEN COALESCE(final_v5_score,v4_total) ELSE final_v5_score END,
                crash_severity_score=CASE WHEN lower(strategy)='radar'
                    THEN COALESCE(crash_severity_score,v4_total) ELSE crash_severity_score END,
                drawdown_24h_ratio=COALESCE(drawdown_24h_ratio,drop_24h),
                volume_rate_multiple=COALESCE(volume_rate_multiple,vol_spike),
                aggressive_buy_ratio=COALESCE(aggressive_buy_ratio,buy_ratio),
                left_leg_drawdown_ratio=COALESCE(left_leg_drawdown_ratio,crash_depth),
                signal_price=COALESCE(signal_price,signal_px),
                size_multiplier=COALESCE(size_multiplier,position_mult),
                forward_return_1m_ratio=COALESCE(forward_return_1m_ratio,ret_1m),
                forward_return_5m_ratio=COALESCE(forward_return_5m_ratio,ret_5m),
                forward_return_15m_ratio=COALESCE(forward_return_15m_ratio,ret_15m),
                forward_return_30m_ratio=COALESCE(forward_return_30m_ratio,ret_30m),
                forward_return_1h_ratio=COALESCE(forward_return_1h_ratio,ret_1h),
                max_favorable_excursion_ratio=COALESCE(max_favorable_excursion_ratio,mfe),
                max_adverse_excursion_ratio=COALESCE(max_adverse_excursion_ratio,mae),
                time_to_mfe_s=COALESCE(time_to_mfe_s,t_mfe),
                time_to_mae_s=COALESCE(time_to_mae_s,t_mae),
                price_source=COALESCE(NULLIF(price_source,''),px_source),
                last_price=COALESCE(last_price,last_px),
                last_stamp_ts_s=COALESCE(last_stamp_ts_s,last_stamp_ts),
                realized_pnl_usdt=COALESCE(realized_pnl_usdt,realized_pnl)
            WHERE created_ts_s IS NULL OR strategy_id IS NULL OR strategy_id=''
               OR setup_type IS NULL OR setup_type='' OR score_model IS NULL OR score_model=''
               OR signal_price IS NULL OR last_price IS NULL OR last_stamp_ts_s IS NULL
            """
            )
            self._conn.execute(
                "INSERT INTO research_schema_migrations(name,applied_ts_s) VALUES(?,?)",
                (migration_name, time.time()),
            )
        self._conn.executescript(
            """
            CREATE INDEX IF NOT EXISTS idx_candidates_episode
                ON candidates(candidate_id, strategy, created_ts);
            CREATE INDEX IF NOT EXISTS idx_candidates_regime
                ON candidates(strategy, config_hash, created_ts);
            CREATE TABLE IF NOT EXISTS funnel_events (
                id            INTEGER PRIMARY KEY AUTOINCREMENT,
                candidate_id  TEXT NOT NULL,
                created_ts    REAL NOT NULL,
                strategy      TEXT NOT NULL,
                symbol        TEXT NOT NULL,
                discovery_id  TEXT,
                discovery_source TEXT,
                stage         TEXT NOT NULL,
                decision      TEXT,
                reason        TEXT,
                context_json  TEXT,
                UNIQUE(candidate_id, stage, decision, reason)
            );
            CREATE INDEX IF NOT EXISTS idx_funnel_stage
                ON funnel_events(strategy, stage, created_ts);
            CREATE INDEX IF NOT EXISTS idx_funnel_candidate
                ON funnel_events(candidate_id, created_ts);
            CREATE TABLE IF NOT EXISTS pool_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_ts_s REAL NOT NULL,
                actual_watchlist_json TEXT NOT NULL,
                shadow_elastic_watchlist_json TEXT NOT NULL,
                actual_warmup_json TEXT NOT NULL,
                shadow_warmup_json TEXT NOT NULL,
                crash_json TEXT NOT NULL,
                forced_json TEXT NOT NULL,
                borrowed_slot_count INTEGER NOT NULL,
                effective_config_json TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS warmup_episode_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                event_ts_s REAL NOT NULL,
                observed_ts_s REAL NOT NULL,
                symbol TEXT NOT NULL,
                kind TEXT NOT NULL,
                peak_vol REAL,
                episode_low REAL,
                cont_hits INTEGER,
                peak_resets INTEGER,
                cascade_level INTEGER,
                warmup_escalated INTEGER,
                first_hit_ts_s REAL,
                last_hit_ts_s REAL,
                break_reason TEXT,
                validation_mode TEXT NOT NULL,
                in_actual_watchlist INTEGER,
                in_shadow_warmup INTEGER,
                shadow_rank INTEGER,
                config_hash TEXT,
                config_hash_schema TEXT,
                code_version TEXT,
                research_schema_version TEXT,
                metrics_json TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_warmup_ep_sym_ts
                ON warmup_episode_events(symbol, event_ts_s);
            CREATE INDEX IF NOT EXISTS idx_warmup_ep_kind_ts
                ON warmup_episode_events(kind, event_ts_s);
            CREATE INDEX IF NOT EXISTS idx_warmup_ep_mode_ts
                ON warmup_episode_events(validation_mode, event_ts_s);
            CREATE TABLE IF NOT EXISTS market_context_series (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_ts_s REAL NOT NULL,
                market_down_ratio REAL,
                market_down_3pct_ratio REAL,
                market_down_5pct_ratio REAL,
                market_median_24h_pct REAL,
                market_breadth_sample INTEGER,
                market_breadth_age_s REAL,
                market_regime_label TEXT,
                market_regime_risk REAL,
                market_regime_flush INTEGER,
                btc_24h_pct REAL,
                btc_realtime_drop REAL,
                active_engine_count INTEGER,
                paper_open_count INTEGER,
                live_open_count INTEGER,
                pending_open_count INTEGER,
                signal_count_60s INTEGER,
                signal_count_300s INTEGER,
                code_version TEXT,
                config_hash TEXT,
                config_hash_schema TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_market_ctx_ts
                ON market_context_series(created_ts_s);
            CREATE TABLE IF NOT EXISTS wall_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts_s REAL NOT NULL,
                symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                price REAL NOT NULL,
                event_kind TEXT NOT NULL,
                peak_notional REAL,
                flicker_n INTEGER,
                fate TEXT,
                bounce_high REAL,
                opposite_follow INTEGER,
                mid_price REAL,
                pool_source TEXT,
                in_crash INTEGER,
                warmup_rank INTEGER,
                feature_version TEXT,
                config_hash TEXT,
                config_hash_schema TEXT,
                code_version TEXT,
                details_json TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_wall_events_sym_ts
                ON wall_events(symbol, ts_s);
            CREATE INDEX IF NOT EXISTS idx_wall_events_kind_ts
                ON wall_events(event_kind, ts_s);
            CREATE TABLE IF NOT EXISTS wall_event_blocks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                start_ts_s REAL NOT NULL,
                end_ts_s REAL NOT NULL,
                event_count INTEGER NOT NULL,
                feature_version TEXT NOT NULL,
                config_hash TEXT,
                config_hash_schema TEXT,
                code_version TEXT,
                codec TEXT NOT NULL,
                raw_bytes INTEGER NOT NULL,
                compressed_bytes INTEGER NOT NULL,
                payload BLOB NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_wall_event_blocks_end
                ON wall_event_blocks(end_ts_s);
            CREATE TABLE IF NOT EXISTS wall_bar_blocks_1s (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                start_ts_s REAL NOT NULL,
                end_ts_s REAL NOT NULL,
                bar_count INTEGER NOT NULL,
                feature_version TEXT NOT NULL,
                codec TEXT NOT NULL,
                raw_bytes INTEGER NOT NULL,
                compressed_bytes INTEGER NOT NULL,
                payload BLOB NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_wall_bar_blocks_end
                ON wall_bar_blocks_1s(end_ts_s);
            CREATE TABLE IF NOT EXISTS wall_raw_frame_blocks (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                capture_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                event_kind TEXT NOT NULL,
                event_ts_s REAL NOT NULL,
                phase TEXT NOT NULL,
                start_ts_s REAL,
                end_ts_s REAL,
                frame_count INTEGER NOT NULL,
                feature_version TEXT NOT NULL,
                codec TEXT NOT NULL,
                raw_bytes INTEGER NOT NULL,
                compressed_bytes INTEGER NOT NULL,
                payload BLOB NOT NULL,
                UNIQUE(capture_id, phase)
            );
            CREATE INDEX IF NOT EXISTS idx_wall_raw_frame_event
                ON wall_raw_frame_blocks(symbol, event_ts_s);
            CREATE TABLE IF NOT EXISTS pool_crowd_fetches (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                fetched_ts_s REAL NOT NULL,
                symbol TEXT NOT NULL,
                pool_source TEXT,
                feature_version TEXT NOT NULL,
                fetch_ok INTEGER NOT NULL,
                success_metrics_json TEXT,
                failed_metrics_json TEXT,
                summary_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_pool_crowd_fetch_sym_ts
                ON pool_crowd_fetches(symbol, fetched_ts_s);
            CREATE TABLE IF NOT EXISTS pool_crowd_series (
                symbol TEXT NOT NULL,
                metric TEXT NOT NULL,
                period TEXT NOT NULL,
                source_ts_ms INTEGER NOT NULL,
                value REAL NOT NULL,
                fetched_ts_s REAL NOT NULL,
                feature_version TEXT NOT NULL,
                PRIMARY KEY(symbol, metric, period, source_ts_ms)
            );
            CREATE INDEX IF NOT EXISTS idx_pool_crowd_series_metric_ts
                ON pool_crowd_series(metric, source_ts_ms);
            CREATE TABLE IF NOT EXISTS paper_micro_meta (
                key TEXT PRIMARY KEY,
                value_json TEXT NOT NULL,
                updated_ts_s REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS paper_micro_events (
                event_id TEXT PRIMARY KEY,
                candidate_id TEXT NOT NULL,
                discovery_id TEXT,
                book_source TEXT NOT NULL DEFAULT 'paper',
                strategy TEXT NOT NULL,
                symbol TEXT NOT NULL,
                event_kind TEXT NOT NULL,
                event_ts_s REAL NOT NULL,
                capture_started_ts_s REAL NOT NULL,
                capture_completed_ts_s REAL NOT NULL,
                scheduled_offset_s REAL NOT NULL,
                actual_offset_s REAL NOT NULL,
                open_event_id TEXT,
                source_event_id TEXT,
                reference_price REAL,
                entry_price REAL,
                exit_price REAL,
                pnl_return_ratio REAL,
                pnl_usdt REAL,
                reason TEXT,
                impact_score_A REAL,
                b_final REAL,
                signal_strength_S REAL,
                gate_ts_s REAL,
                fill_ts_s REAL,
                execution_observed_ts_s REAL,
                position_opened_ts_s REAL,
                trade_frame_observed_ts_s REAL,
                book_observed_ts_s REAL,
                crowd_fetched_ts_s REAL,
                fill_book_snapshot_id TEXT,
                fill_source TEXT,
                fill_model TEXT,
                fill_fallback_used INTEGER,
                gross_pnl_return_ratio REAL,
                net_pnl_return_ratio REAL,
                net_pnl_usdt REAL,
                fees_usdt REAL,
                config_hash_schema TEXT,
                config_hash TEXT,
                code_version TEXT,
                collection_started_ts_s REAL,
                snapshot_schema TEXT NOT NULL,
                source_manifest_hash TEXT,
                book_snapshot_id TEXT,
                wall_scan_id TEXT,
                crowd_bundle_id TEXT,
                snapshot_json TEXT NOT NULL,
                quality_json TEXT NOT NULL,
                source_manifest_json TEXT NOT NULL,
                event_payload_json TEXT NOT NULL,
                recorded_ts_s REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_paper_micro_event_time
                ON paper_micro_events(event_ts_s DESC);
            CREATE INDEX IF NOT EXISTS idx_paper_micro_symbol_time
                ON paper_micro_events(symbol,event_ts_s DESC);
            CREATE TABLE IF NOT EXISTS paper_micro_bars_1s (
                event_id TEXT NOT NULL,
                candidate_id TEXT NOT NULL,
                discovery_id TEXT,
                symbol TEXT NOT NULL,
                episode_kind TEXT NOT NULL,
                episode_event_ts_s REAL NOT NULL,
                bucket_ts_s INTEGER NOT NULL,
                open_price REAL NOT NULL,
                high_price REAL NOT NULL,
                low_price REAL NOT NULL,
                close_price REAL NOT NULL,
                aggressive_buy_notional_usdt REAL NOT NULL,
                aggressive_sell_notional_usdt REAL NOT NULL,
                aggressive_buy_qty REAL NOT NULL,
                aggressive_sell_qty REAL NOT NULL,
                trade_count INTEGER NOT NULL,
                buy_trade_count INTEGER NOT NULL,
                sell_trade_count INTEGER NOT NULL,
                buy_top5_notional_usdt REAL,
                sell_top5_notional_usdt REAL,
                buy_max_notional_usdt REAL,
                sell_max_notional_usdt REAL,
                first_event_ts_ms INTEGER,
                last_event_ts_ms INTEGER,
                max_gap_ms INTEGER,
                has_trade INTEGER NOT NULL,
                feed_status TEXT NOT NULL,
                stream_gap_flag INTEGER NOT NULL,
                source_feature_version TEXT NOT NULL,
                recorded_ts_s REAL NOT NULL,
                PRIMARY KEY(event_id,bucket_ts_s)
            );
            CREATE INDEX IF NOT EXISTS idx_paper_micro_bars_candidate_time
                ON paper_micro_bars_1s(candidate_id,bucket_ts_s);
            CREATE INDEX IF NOT EXISTS idx_paper_micro_bars_symbol_time
                ON paper_micro_bars_1s(symbol,bucket_ts_s);
            CREATE TABLE IF NOT EXISTS paper_micro_episodes (
                event_id TEXT PRIMARY KEY,
                candidate_id TEXT NOT NULL,
                discovery_id TEXT,
                symbol TEXT NOT NULL,
                episode_kind TEXT NOT NULL,
                collection_started_ts_s REAL,
                normalizer_json TEXT NOT NULL DEFAULT '{}',
                event_ts_s REAL NOT NULL,
                reference_price REAL,
                expected_start_ts_s INTEGER NOT NULL,
                expected_end_ts_s INTEGER NOT NULL,
                last_written_ts_s INTEGER NOT NULL,
                status TEXT NOT NULL,
                restart_count INTEGER NOT NULL DEFAULT 0,
                actual_bar_count INTEGER NOT NULL DEFAULT 0,
                expected_bar_count INTEGER NOT NULL DEFAULT 0,
                missing_bar_count INTEGER NOT NULL DEFAULT 0,
                trade_bar_count INTEGER NOT NULL DEFAULT 0,
                zero_trade_bar_count INTEGER NOT NULL DEFAULT 0,
                disconnected_bar_count INTEGER NOT NULL DEFAULT 0,
                unobserved_bar_count INTEGER NOT NULL DEFAULT 0,
                max_gap_s INTEGER,
                outcome_json TEXT NOT NULL DEFAULT '{}',
                created_ts_s REAL NOT NULL,
                updated_ts_s REAL NOT NULL,
                completed_ts_s REAL
            );
            CREATE INDEX IF NOT EXISTS idx_paper_micro_episode_status_end
                ON paper_micro_episodes(status,expected_end_ts_s);
            CREATE INDEX IF NOT EXISTS idx_paper_micro_episode_candidate
                ON paper_micro_episodes(candidate_id,event_ts_s);
            """
        )
        # 同一在途纸仓需要在每个纪元各有一条 bridge。
        # 真钱与纸仓可共用 candidate_id，唯一键必须带 book_source。
        self._ensure_paper_micro_book_source()
        now_paper = time.time()
        if paper_contract_reset:
            self._conn.execute(
                "INSERT INTO paper_micro_meta(key,value_json,updated_ts_s) VALUES(?,?,?) "
                "ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,"
                "updated_ts_s=excluded.updated_ts_s",
                (
                    "collection_contract_version",
                    json.dumps(COLLECTION_CONTRACT_VERSION), now_paper,
                ),
            )
            self._conn.execute(
                "INSERT INTO paper_micro_meta(key,value_json,updated_ts_s) VALUES(?,?,?) "
                "ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,"
                "updated_ts_s=excluded.updated_ts_s",
                ("cutover_ts_s", json.dumps(now_paper), now_paper),
            )
            self._conn.execute(
                "INSERT INTO paper_micro_meta(key,value_json,updated_ts_s) VALUES(?,?,?) "
                "ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,"
                "updated_ts_s=excluded.updated_ts_s",
                (
                    "previous_contract_version",
                    json.dumps(current_contract or "unversioned"), now_paper,
                ),
            )
            self._conn.execute(
                "INSERT INTO paper_micro_meta(key,value_json,updated_ts_s) VALUES(?,?,?) "
                "ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,"
                "updated_ts_s=excluded.updated_ts_s",
                ("last_contract_reset_ts_s", json.dumps(now_paper), now_paper),
            )
        else:
            self._conn.execute(
                "INSERT OR IGNORE INTO paper_micro_meta(key,value_json,updated_ts_s) "
                "VALUES('cutover_ts_s',?,?)",
                (json.dumps(now_paper), now_paper),
            )
        funnel_existing = {
            row[1] for row in self._conn.execute("PRAGMA table_info(funnel_events)").fetchall()
        }
        for name in ("discovery_id", "discovery_source"):
            if name not in funnel_existing:
                self._conn.execute(f"ALTER TABLE funnel_events ADD COLUMN {name} TEXT")
        for name in ("event_ts_s", "observed_ts_s"):
            if name not in funnel_existing:
                self._conn.execute(f"ALTER TABLE funnel_events ADD COLUMN {name} REAL")
        funnel_migration_name = "funnel_event_timestamps_v4"
        funnel_migrated = self._conn.execute(
            "SELECT 1 FROM research_schema_migrations WHERE name=?",
            (funnel_migration_name,),
        ).fetchone()
        if not funnel_migrated:
            self._conn.execute(
                "UPDATE funnel_events SET event_ts_s=COALESCE(event_ts_s,created_ts),"
                "observed_ts_s=COALESCE(observed_ts_s,created_ts) "
                "WHERE event_ts_s IS NULL OR observed_ts_s IS NULL"
            )
            self._conn.execute(
                "INSERT INTO research_schema_migrations(name,applied_ts_s) VALUES(?,?)",
                (funnel_migration_name, time.time()),
            )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_funnel_discovery "
            "ON funnel_events(discovery_id, created_ts)"
        )
        micro_columns_sql = ",\n".join(
            f"{name} {typ}"
            for name, typ in (
                _MICROSTRUCTURE_BASE_COLUMNS
                + _MICROSTRUCTURE_WINDOW_COLUMNS
                + _MICROSTRUCTURE_EXT_COLUMNS
                + _MICROSTRUCTURE_P3_COLUMNS
            )
        )
        self._conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS microstructure_frames (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                {micro_columns_sql}
            )
            """
        )
        # 只保留两组研究关联索引，避免高频周期帧产生额外写放大。
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_microstructure_discovery_time "
            "ON microstructure_frames(discovery_id, frame_end_ts_ms)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_microstructure_candidate_time "
            "ON microstructure_frames(candidate_id, frame_end_ts_ms)"
        )
        # v2 迁移：已存在的表补齐逐笔分布/亚秒 snapback 列（fail-open）
        micro_existing = {
            row[1]
            for row in self._conn.execute(
                "PRAGMA table_info(microstructure_frames)"
            ).fetchall()
        }
        for name, typ in _MICROSTRUCTURE_EXT_COLUMNS:
            if name not in micro_existing:
                self._conn.execute(
                    f"ALTER TABLE microstructure_frames ADD COLUMN {name} {typ}"
                )
        for name, typ in _MICROSTRUCTURE_P3_COLUMNS:
            if name not in micro_existing:
                self._conn.execute(
                    f"ALTER TABLE microstructure_frames ADD COLUMN {name} {typ}"
                )
        self._conn.commit()

    def record(
        self,
        *,
        symbol: str,
        direction: str,
        decision: str,
        strategy: str = "",
        strategy_id: str = "",
        signal_px: Optional[float] = None,
        signal_price: Optional[float] = None,
        reject_reason: str = "",
        regime_flags: Optional[list] = None,
        entry_type: str = "",
        setup_type: str = "",
        score_model: str = "",
        v4_total: Optional[float] = None,
        base_v4_score: Optional[float] = None,
        final_v5_score: Optional[float] = None,
        crash_severity_score: Optional[float] = None,
        v4_components: Optional[dict] = None,
        base_v4_components: Optional[dict] = None,
        v5_components: Optional[dict] = None,
        metrics: Optional[dict] = None,
        drop_24h: float = 0.0,
        drawdown_24h_ratio: Optional[float] = None,
        vol_spike: float = 0.0,
        volume_rate_multiple: Optional[float] = None,
        buy_ratio: float = 0.0,
        aggressive_buy_ratio: Optional[float] = None,
        crash_depth: float = 0.0,
        left_leg_drawdown_ratio: Optional[float] = None,
        position_mult: float = 1.0,
        size_multiplier: Optional[float] = None,
        config_hash_str: str = "",
        btc_regime: str = "",
        candidate_id: str = "",
        discovery_id: str = "",
        discovery_source: str = "",
        pool_entered_ts_s: Optional[float] = None,
        engine_started_ts_s: Optional[float] = None,
        first_trade_coverage_s: Optional[float] = None,
        pool_residence_duration_s: Optional[float] = None,
        warmup_rank: Optional[int] = None,
        crash_rank: Optional[int] = None,
        was_in_actual_watchlist: Optional[bool] = None,
        was_in_shadow_elastic_watchlist: Optional[bool] = None,
        event_ts_s: Optional[float] = None,
        observed_ts_s: Optional[float] = None,
        code_version: str = "",
        v5_evaluated: Optional[bool] = None,
        impact_score_A: Optional[float] = None,
        signal_strength_S: Optional[float] = None,
        a_components: Optional[dict] = None,
        abs_evaluated: Optional[bool] = None,
    ) -> Optional[int]:
        """在决策点写入一条候选记录。返回 row id；失败返回 None（fail-open，绝不影响主流程）。"""
        # ABS 现网参数 → 研究库物理列（列名冻结自 research schema，勿在业务层再叫旧评分）
        if impact_score_A is not None and base_v4_score is None:
            base_v4_score = float(impact_score_A)
        if signal_strength_S is not None and final_v5_score is None:
            final_v5_score = float(signal_strength_S)
        if a_components is not None and base_v4_components is None:
            base_v4_components = dict(a_components)
        if abs_evaluated is not None and v5_evaluated is None:
            v5_evaluated = bool(abs_evaluated)
        observed_ts_s = float(observed_ts_s if observed_ts_s is not None else time.time())
        if event_ts_s is None:
            event_ts_s = observed_ts_s
        if self._buffer_write("record", {
            key: value for key, value in locals().items() if key != "self"
        }):
            return None
        try:
            now = float(event_ts_s)
            if now <= 0 or now > observed_ts_s + 5:
                now = observed_ts_s
            canonical_strategy = normalize_strategy_id(strategy_id or strategy)
            candidate_id = candidate_id or new_candidate_id(canonical_strategy, symbol)
            canonical_setup = setup_type or entry_type
            canonical_signal_price = float(
                signal_price if signal_price is not None else signal_px or 0.0
            )
            canonical_final_v5 = final_v5_score
            if (canonical_final_v5 is None and canonical_strategy == "r45"
                    and v5_evaluated is None):
                canonical_final_v5 = v4_total
            canonical_v5_evaluated = int(bool(
                v5_evaluated if v5_evaluated is not None
                else (canonical_strategy == "r45" and canonical_final_v5 is not None
                      and bool(v5_components))
            ))
            canonical_crash_score = crash_severity_score
            if canonical_crash_score is None and canonical_strategy == "radar":
                canonical_crash_score = v4_total
            canonical_base_components = dict(base_v4_components or {})
            canonical_v5_components = dict(v5_components or {})
            legacy_components = dict(v4_components or {
                **canonical_base_components, **canonical_v5_components,
            })
            canonical_score_model = score_model or {
                "r45": "r45_v5", "radar": "radar_v1",
            }.get(canonical_strategy, canonical_strategy)
            canonical_drawdown = float(
                drawdown_24h_ratio if drawdown_24h_ratio is not None else drop_24h
            )
            canonical_volume = float(
                volume_rate_multiple if volume_rate_multiple is not None else vol_spike
            )
            canonical_buy_ratio = float(
                aggressive_buy_ratio if aggressive_buy_ratio is not None else buy_ratio
            )
            canonical_left_leg = float(
                left_leg_drawdown_ratio if left_leg_drawdown_ratio is not None else crash_depth
            )
            canonical_size_multiplier = float(
                size_multiplier if size_multiplier is not None else position_mult
            )
            # mfe/mae/t_mfe/t_mae 显式初始化为 0.0（而非留 NULL）：候选记录起点 age=0 时
            # 价格恒等于 signal_px，收益恒为 0，这就是路径的真实起点。留 NULL 会导致
            # 首次打标误把"首个采样点的 ret"同时当成 MFE 和 MAE（哪怕它是 +2%），彻底破坏极值语义。
            with self._lock:
                existing_row = self._conn.execute(
                    "SELECT id FROM candidates WHERE candidate_id=? ORDER BY id LIMIT 1",
                    (candidate_id,),
                ).fetchone()
                if existing_row:
                    # D1：同 candidate 后续 emit/打分走 UPDATE，避免首写即死锁 V5
                    if canonical_v5_evaluated or decision in {
                        "emitted", "paper_trading", "rejected",
                    }:
                        self._update_candidate_progress_unlocked(
                            candidate_id=candidate_id,
                            decision=decision,
                            reject_reason=reject_reason,
                            score_model=canonical_score_model,
                            base_v4_score=base_v4_score,
                            final_v5_score=canonical_final_v5,
                            base_v4_components=canonical_base_components,
                            v5_components=canonical_v5_components,
                            metrics=metrics,
                            aggressive_buy_ratio=canonical_buy_ratio,
                            size_multiplier=canonical_size_multiplier,
                            signal_price=canonical_signal_price,
                            v5_evaluated=bool(canonical_v5_evaluated),
                            event_ts_s=now,
                        )
                    return int(existing_row[0])
                cur = self._conn.execute(
                    """
                    INSERT INTO candidates (
                        created_ts, symbol, strategy, direction, decision, reject_reason,
                        regime_flags, entry_type, v4_total, v4_components, drop_24h,
                        vol_spike, buy_ratio, crash_depth, signal_px, position_mult,
                        config_hash, btc_regime, last_px, last_stamp_ts, candidate_id,
                        mfe, mae, t_mfe, t_mae, done,
                        created_ts_s,strategy_id,setup_type,score_model,
                        base_v4_score,final_v5_score,crash_severity_score,
                        base_v4_components,v5_components,metrics_json,
                        drawdown_24h_ratio,volume_rate_multiple,aggressive_buy_ratio,
                        left_leg_drawdown_ratio,signal_price,size_multiplier,
                        max_favorable_excursion_ratio,max_adverse_excursion_ratio,
                        time_to_mfe_s,time_to_mae_s,last_price,last_stamp_ts_s
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0.0,0.0,0.0,0.0,0,
                              ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0.0,0.0,0.0,0.0,?,?)
                    """,
                    (
                        now, symbol, canonical_strategy, direction, decision, reject_reason,
                        json.dumps(regime_flags or [], ensure_ascii=False), canonical_setup,
                        float(v4_total or canonical_final_v5 or canonical_crash_score or 0.0),
                        json.dumps(legacy_components, ensure_ascii=False),
                        canonical_drawdown, canonical_volume, canonical_buy_ratio,
                        canonical_left_leg, canonical_signal_price,
                        canonical_size_multiplier, config_hash_str, btc_regime,
                        canonical_signal_price, now, candidate_id,
                        now, canonical_strategy, canonical_setup, canonical_score_model,
                        base_v4_score, canonical_final_v5, canonical_crash_score,
                        json.dumps(canonical_base_components, ensure_ascii=False),
                        json.dumps(canonical_v5_components, ensure_ascii=False),
                        json.dumps(metrics or {}, ensure_ascii=False),
                        canonical_drawdown, canonical_volume, canonical_buy_ratio,
                        canonical_left_leg, canonical_signal_price,
                        canonical_size_multiplier, canonical_signal_price, now,
                    ),
                )
                metrics_payload = dict(metrics or {})
                data_eligibility = metrics_payload.get("data_eligibility")
                self._conn.execute(
                    """
                    UPDATE candidates SET
                        signal_emitted_ts_s=?,
                        data_eligibility_json=?,
                        discovery_id=?,discovery_source=?,pool_entered_ts_s=?,
                        engine_started_ts_s=?,first_trade_coverage_s=?,
                        pool_residence_duration_s=?,warmup_rank=?,crash_rank=?,
                        was_in_actual_watchlist=?,was_in_shadow_elastic_watchlist=?
                        ,code_version=?,config_hash_schema=?,research_schema_version=?,
                        observed_ts_s=?,label_quality_json=?,
                        v5_evaluated=?
                    WHERE id=?
                    """,
                    (
                        now if decision in ("emitted", "paper_trading", "dry_run", "taken") else None,
                        json.dumps(data_eligibility, ensure_ascii=False)
                        if data_eligibility else None,
                        discovery_id or None, discovery_source or None,
                        pool_entered_ts_s, engine_started_ts_s, first_trade_coverage_s,
                        pool_residence_duration_s, warmup_rank, crash_rank,
                        int(was_in_actual_watchlist) if was_in_actual_watchlist is not None else None,
                        int(was_in_shadow_elastic_watchlist) if was_in_shadow_elastic_watchlist is not None else None,
                        code_version or _CODE_VERSION,
                        TRADING_CFG_SCHEMA if config_hash_str else None,
                        _RESEARCH_SCHEMA_VERSION,
                        observed_ts_s, "{}", canonical_v5_evaluated,
                        cur.lastrowid,
                    ),
                )
                self._conn.commit()
            self.record_funnel_event(
                candidate_id=candidate_id, strategy=canonical_strategy, symbol=symbol,
                discovery_id=discovery_id, discovery_source=discovery_source,
                stage="candidate_recorded", decision=decision,
                reason=reject_reason, context={"row_id": cur.lastrowid},
                event_ts_s=now, observed_ts_s=observed_ts_s,
            )
            return cur.lastrowid
        except Exception as e:
            log.warning(f"研究记录写入失败（忽略，不影响交易）: {e}")
            self._raise_in_writer(e)
            return None

    def _update_candidate_progress_unlocked(
        self,
        *,
        candidate_id: str,
        decision: str = "",
        reject_reason: str = "",
        score_model: str = "",
        base_v4_score: Optional[float] = None,
        final_v5_score: Optional[float] = None,
        base_v4_components: Optional[dict] = None,
        v5_components: Optional[dict] = None,
        metrics: Optional[dict] = None,
        aggressive_buy_ratio: Optional[float] = None,
        size_multiplier: Optional[float] = None,
        signal_price: Optional[float] = None,
        v5_evaluated: bool = False,
        event_ts_s: Optional[float] = None,
    ) -> None:
        """同 candidate 进度回填（调用方已持锁）。不覆盖已有影子 A/B/S 列。"""
        sets: dict[str, object] = {}
        if decision:
            sets["decision"] = decision
        if reject_reason:
            sets["reject_reason"] = reject_reason
        if score_model:
            sets["score_model"] = score_model
        if base_v4_score is not None:
            sets["base_v4_score"] = float(base_v4_score)
            sets["v4_total"] = float(base_v4_score)
        if final_v5_score is not None:
            sets["final_v5_score"] = float(final_v5_score)
            sets["v4_total"] = float(final_v5_score)
        if base_v4_components is not None:
            sets["base_v4_components"] = json.dumps(
                base_v4_components, ensure_ascii=False, default=str,
            )
        if v5_components is not None:
            sets["v5_components"] = json.dumps(
                v5_components, ensure_ascii=False, default=str,
            )
        if metrics is not None:
            # 合并而非整表覆盖，保留 update_shadow_abs 写入的 shadow_abs / shadow_abs_b 诊断
            raw = self._conn.execute(
                "SELECT metrics_json FROM candidates WHERE candidate_id=? LIMIT 1",
                (candidate_id,),
            ).fetchone()
            try:
                base = json.loads((raw[0] if raw else None) or "{}")
            except Exception:
                base = {}
            if not isinstance(base, dict):
                base = {}
            incoming = dict(metrics) if isinstance(metrics, dict) else {}
            preserved = dict(base)
            preserved.update(incoming)
            for keep in ("shadow_abs", "shadow_abs_b"):
                if keep not in incoming and keep in base:
                    preserved[keep] = base[keep]
                elif (
                    keep in base and keep in incoming
                    and isinstance(base[keep], dict)
                    and isinstance(incoming[keep], dict)
                ):
                    merged = dict(base[keep])
                    merged.update(incoming[keep])
                    preserved[keep] = merged
            sets["metrics_json"] = json.dumps(preserved, ensure_ascii=False, default=str)
        if aggressive_buy_ratio is not None:
            sets["aggressive_buy_ratio"] = float(aggressive_buy_ratio)
            sets["buy_ratio"] = float(aggressive_buy_ratio)
        if size_multiplier is not None:
            sets["size_multiplier"] = float(size_multiplier)
            sets["position_mult"] = float(size_multiplier)
        if signal_price is not None:
            sets["signal_price"] = float(signal_price)
            sets["signal_px"] = float(signal_price)
            sets["last_price"] = float(signal_price)
            sets["last_px"] = float(signal_price)
        if v5_evaluated:
            sets["v5_evaluated"] = 1
            if decision in ("emitted", "paper_trading", "dry_run", "taken"):
                sets["signal_emitted_ts_s"] = float(
                    event_ts_s if event_ts_s is not None else time.time()
                )
        if not sets:
            return
        cols = ", ".join(f"{k}=?" for k in sets)
        vals = list(sets.values()) + [candidate_id]
        self._conn.execute(
            f"UPDATE candidates SET {cols} WHERE candidate_id=?", vals,
        )
        self._conn.commit()

    def update_shadow_abs(
        self,
        *,
        candidate_id: str,
        stage_pre_left: Optional[str] = None,
        stage_post_left: Optional[str] = None,
        stage_prob_status: str = "unavailable",
        impact_score_A: Optional[float] = None,
        impact_A_components: Optional[dict] = None,
        b_core: Optional[float] = None,
        b_components: Optional[dict] = None,
        trap_hit: Optional[bool] = None,
        trap_mult: Optional[float] = None,
        regime_mult: Optional[float] = None,
        b_final: Optional[float] = None,
        signal_strength_S: Optional[float] = None,
        shadow_score_model: str = "a_b_s_v1",
        a_availability: Optional[dict] = None,
        b_availability: Optional[dict] = None,
        merge_metrics: Optional[dict] = None,
        _replace_metric_keys: tuple[str, ...] = (),
    ) -> int:
        """D1：同 candidate 回填影子 A/B/S 列；不改真钱 V4/V5 语义。

        _replace_metric_keys is internal queue-composition metadata: a nested
        metrics value replaced earlier in the batch must not revive DB keys.
        """
        if not candidate_id:
            return 0
        payload = {
            key: value for key, value in locals().items() if key != "self"
        }
        if self._buffer_write("update_shadow_abs", payload):
            return 0
        try:
            with self._lock:
                sets: dict[str, object] = {
                    "shadow_score_model": shadow_score_model or "a_b_s_v1",
                    "stage_prob_status": stage_prob_status or "unavailable",
                }
                if stage_pre_left is not None:
                    # 禁止回写改写：仅当原值为空时写入
                    row = self._conn.execute(
                        "SELECT stage_pre_left FROM candidates WHERE candidate_id=? LIMIT 1",
                        (candidate_id,),
                    ).fetchone()
                    if row is None:
                        return 0
                    if not row[0]:
                        sets["stage_pre_left"] = stage_pre_left
                if stage_post_left is not None:
                    sets["stage_post_left"] = stage_post_left
                if impact_score_A is not None:
                    sets["impact_score_A"] = float(impact_score_A)
                if impact_A_components is not None:
                    sets["impact_A_components"] = json.dumps(
                        impact_A_components, ensure_ascii=False, default=str,
                    )
                if b_core is not None:
                    sets["b_core"] = float(b_core)
                if b_components is not None:
                    sets["b_components"] = json.dumps(
                        b_components, ensure_ascii=False, default=str,
                    )
                if trap_hit is not None:
                    sets["trap_hit"] = 1 if trap_hit else 0
                if trap_mult is not None:
                    sets["trap_mult"] = float(trap_mult)
                if regime_mult is not None:
                    sets["regime_mult"] = float(regime_mult)
                if b_final is not None:
                    sets["b_final"] = float(b_final)
                if signal_strength_S is not None:
                    sets["signal_strength_S"] = float(signal_strength_S)
                if isinstance(a_availability, dict) and a_availability:
                    sets["a_input_present"] = json.dumps(
                        a_availability.get("present") or {},
                        ensure_ascii=False, default=str,
                    )
                    sets["a_missing_inputs"] = ",".join(
                        a_availability.get("missing_inputs") or []
                    )
                    reach = a_availability.get("reachable_max")
                    if reach is not None:
                        sets["a_reachable_max"] = float(reach)
                if isinstance(b_availability, dict) and b_availability:
                    denom = b_availability.get("avail")
                    if denom is not None:
                        sets["b_avail_denom"] = float(denom)
                    sets["b_input_present"] = json.dumps(
                        b_availability.get("present") or {},
                        ensure_ascii=False, default=str,
                    )
                    # 缺数据却仍占分母的项，即真正被压分的那些
                    sets["b_zeroed_in_denom"] = ",".join(
                        b_availability.get("zeroed_in_denom") or []
                    )
                    ratio = b_availability.get("missing_weight_ratio")
                    if ratio is not None:
                        sets["b_missing_weight_ratio"] = float(ratio)
                    sets["b_absorb_mode"] = str(b_availability.get("absorb_mode") or "")
                    sets["b_book_src"] = str(b_availability.get("book_src") or "")
                    sets["b_oi_src"] = str(b_availability.get("oi_src") or "")
                if merge_metrics:
                    raw = self._conn.execute(
                        "SELECT metrics_json FROM candidates WHERE candidate_id=? LIMIT 1",
                        (candidate_id,),
                    ).fetchone()
                    try:
                        base = json.loads((raw[0] if raw else None) or "{}")
                    except Exception:
                        base = {}
                    if not isinstance(base, dict):
                        base = {}
                    incoming = dict(merge_metrics) if isinstance(merge_metrics, dict) else {}
                    preserved = dict(base)
                    preserved.update(incoming)
                    for keep in ("shadow_abs", "shadow_abs_b"):
                        if keep not in incoming and keep in base:
                            preserved[keep] = base[keep]
                        elif (
                            keep not in _replace_metric_keys
                            and keep in base and keep in incoming
                            and isinstance(base[keep], dict)
                            and isinstance(incoming[keep], dict)
                        ):
                            merged = dict(base[keep])
                            merged.update(incoming[keep])
                            preserved[keep] = merged
                    sets["metrics_json"] = json.dumps(preserved, ensure_ascii=False, default=str)
                cols = ", ".join(f"{k}=?" for k in sets)
                vals = list(sets.values()) + [candidate_id]
                cur = self._conn.execute(
                    f"UPDATE candidates SET {cols} WHERE candidate_id=?", vals,
                )
                self._conn.commit()
                return max(0, int(cur.rowcount or 0))
        except Exception as exc:
            log.debug(f"影子 A/B/S 回填失败: {exc}")
            self._raise_in_writer(exc)
            return 0

    def get_impact_score_A(self, candidate_id: str) -> Optional[float]:
        """只读取回已落库的冲击分 A；供确认阶段在内存缓存丢失时回退。"""
        if not candidate_id:
            return None
        try:
            with self._lock:
                row = self._conn.execute(
                    "SELECT impact_score_A FROM candidates WHERE candidate_id=? LIMIT 1",
                    (candidate_id,),
                ).fetchone()
            if row is None or row[0] is None:
                return None
            return float(row[0])
        except Exception:
            return None

    def record_funnel_event(
        self, *, candidate_id: str, strategy: str, symbol: str, stage: str,
        decision: str = "", reason: str = "", context: Optional[dict] = None,
        discovery_id: str = "", discovery_source: str = "",
        event_ts_s: Optional[float] = None, observed_ts_s: Optional[float] = None,
    ) -> Optional[int]:
        """追加候选漏斗事件；同 episode 的同一关卡结论幂等。"""
        if not candidate_id:
            # 没有 episode 的保护单/外部单属于 OMS 运维事件，不能伪造研究候选污染漏斗。
            return None
        observed_ts_s = float(observed_ts_s if observed_ts_s is not None else time.time())
        if event_ts_s is None:
            event_ts_s = observed_ts_s
        if self._buffer_write("record_funnel_event", {
            key: value for key, value in locals().items() if key != "self"
        }):
            return None
        try:
            with self._lock:
                if not discovery_id:
                    linked = self._conn.execute(
                        "SELECT discovery_id,discovery_source FROM candidates "
                        "WHERE candidate_id=? AND discovery_id IS NOT NULL "
                        "ORDER BY id DESC LIMIT 1", (candidate_id,),
                    ).fetchone()
                    if linked:
                        discovery_id = linked[0] or ""
                        discovery_source = discovery_source or linked[1] or ""
                cur = self._conn.execute(
                    """
                    INSERT OR IGNORE INTO funnel_events(
                        candidate_id,created_ts,strategy,symbol,discovery_id,discovery_source,
                        stage,decision,reason,context_json,event_ts_s,observed_ts_s
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                    """,
                    (
                        candidate_id, float(event_ts_s), strategy, symbol,
                        discovery_id or None, discovery_source or None, stage,
                        decision, reason, json.dumps(context or {}, ensure_ascii=False, default=str),
                        float(event_ts_s), observed_ts_s,
                    ),
                )
                self._conn.commit()
                return cur.lastrowid if cur.rowcount else None
        except Exception as exc:
            log.debug(f"研究漏斗事件写入失败: {exc}")
            self._raise_in_writer(exc)
            return None

    def link_discovery(self, *, discovery_id: str, discovery_source: str = "",
                       warmup_rank: Optional[int] = None,
                       crash_rank: Optional[int] = None,
                       engine_started_ts_s: Optional[float] = None,
                       first_trade_coverage_s: Optional[float] = None,
                       pool_residence_duration_s: Optional[float] = None) -> int:
        """回填一次 discovery 的来源/池排名/接入时间；纯研究，不影响选择。"""
        if not discovery_id:
            return 0
        if self._buffer_write("link_discovery", {
            key: value for key, value in locals().items() if key != "self"
        }):
            return 0
        sets: dict[str, object] = {}
        if discovery_source:
            sets["discovery_source"] = discovery_source
        if warmup_rank is not None:
            sets["warmup_rank"] = warmup_rank
        if crash_rank is not None:
            sets["crash_rank"] = crash_rank
        if engine_started_ts_s is not None:
            sets["engine_started_ts_s"] = engine_started_ts_s
        if first_trade_coverage_s is not None:
            sets["first_trade_coverage_s"] = first_trade_coverage_s
        if pool_residence_duration_s is not None:
            sets["pool_residence_duration_s"] = pool_residence_duration_s
        if not sets:
            return 0
        try:
            with self._lock:
                cols = ",".join(f"{key}=?" for key in sets)
                cur = self._conn.execute(
                    f"UPDATE candidates SET {cols} WHERE discovery_id=?",
                    list(sets.values()) + [discovery_id],
                )
                self._conn.commit()
                return int(cur.rowcount)
        except Exception as exc:
            log.debug(f"discovery 回填失败: {exc}")
            self._raise_in_writer(exc)
            return 0

    def record_pool_snapshot(self, *, actual_watchlist: list[str],
                             shadow_elastic_watchlist: list[str],
                             actual_warmup: list[str], shadow_warmup: list[str],
                             crash: list[str], forced: list[str],
                             borrowed_slot_count: int, effective_config: dict,
                             event_ts_s: Optional[float] = None) -> Optional[int]:
        """记录固定池与弹性影子池的一次集合变化。"""
        event_ts_s = float(event_ts_s if event_ts_s is not None else time.time())
        if self._buffer_write("record_pool_snapshot", {
            key: value for key, value in locals().items() if key != "self"
        }):
            return None
        try:
            with self._lock:
                cur = self._conn.execute(
                    """
                    INSERT INTO pool_snapshots(
                        created_ts_s,actual_watchlist_json,shadow_elastic_watchlist_json,
                        actual_warmup_json,shadow_warmup_json,crash_json,forced_json,
                        borrowed_slot_count,effective_config_json
                    ) VALUES(?,?,?,?,?,?,?,?,?)
                    """,
                    (
                        event_ts_s, json.dumps(actual_watchlist, ensure_ascii=False),
                        json.dumps(shadow_elastic_watchlist, ensure_ascii=False),
                        json.dumps(actual_warmup, ensure_ascii=False),
                        json.dumps(shadow_warmup, ensure_ascii=False),
                        json.dumps(crash, ensure_ascii=False),
                        json.dumps(forced, ensure_ascii=False), int(borrowed_slot_count),
                        json.dumps(effective_config, ensure_ascii=False, default=str),
                    ),
                )
                self._conn.commit()
                return cur.lastrowid
        except Exception as exc:
            log.debug(f"双池影子快照写入失败: {exc}")
            self._raise_in_writer(exc)
            return None

    def record_market_context(self, ctx: dict) -> Optional[int]:
        """全局大盘上下文时序，一个周期一行。

        为什么用时序表而不是给每个拒点复制一份：大盘广度、regime、拥挤度对同一
        时刻的所有候选都一样，逐候选存是纯冗余。存成时序后，开单的和被拒的都能
        按时间 join 回来，对照组不用再单独拍一套快照。

        只记账，不参与开平仓；写失败一律吞掉。
        """
        ctx = ctx if isinstance(ctx, dict) else {}
        cols = (
            "created_ts_s", "market_down_ratio", "market_down_3pct_ratio",
            "market_down_5pct_ratio", "market_median_24h_pct",
            "market_breadth_sample", "market_breadth_age_s",
            "market_regime_label", "market_regime_risk", "market_regime_flush",
            "btc_24h_pct", "btc_realtime_drop", "active_engine_count",
            "paper_open_count", "live_open_count", "pending_open_count",
            "signal_count_60s", "signal_count_300s",
            "code_version", "config_hash", "config_hash_schema",
        )
        if self._buffer_write("record_market_context", {"ctx": ctx}):
            return None
        try:
            with self._lock:
                cur = self._conn.execute(
                    f"INSERT INTO market_context_series({','.join(cols)}) "
                    f"VALUES({','.join('?' * len(cols))})",
                    tuple(ctx.get(c) for c in cols),
                )
                self._conn.commit()
                return cur.lastrowid
        except Exception as exc:
            log.debug(f"大盘上下文时序写入失败(忽略): {exc}")
            self._raise_in_writer(exc)
            return None

    def record_warmup_episode_event(
        self,
        *,
        symbol: str,
        kind: str,
        event_ts_s: float,
        peak_vol: Optional[float] = None,
        episode_low: Optional[float] = None,
        cont_hits: Optional[int] = None,
        peak_resets: Optional[int] = None,
        cascade_level: Optional[int] = None,
        warmup_escalated: bool = False,
        first_hit_ts_s: Optional[float] = None,
        last_hit_ts_s: Optional[float] = None,
        break_reason: str = "",
        validation_mode: str = "b",
        in_actual_watchlist: Optional[bool] = None,
        in_shadow_warmup: Optional[bool] = None,
        shadow_rank: Optional[int] = None,
        config_hash: str = "",
        config_hash_schema: str = "trading_cfg_v1",
        code_version: str = "",
        metrics: Optional[dict] = None,
        observed_ts_s: Optional[float] = None,
    ) -> Optional[int]:
        """预选 episode 事件账本（影子旁路，fail-open）。"""
        observed_ts_s = float(observed_ts_s if observed_ts_s is not None else time.time())
        mode = (validation_mode or "b").strip().lower()
        if mode not in {"a", "b", "c"}:
            mode = "b"
        payload = {
            "symbol": symbol, "kind": kind, "event_ts_s": float(event_ts_s),
            "peak_vol": peak_vol, "episode_low": episode_low,
            "cont_hits": cont_hits, "peak_resets": peak_resets,
            "cascade_level": cascade_level,
            "warmup_escalated": bool(warmup_escalated),
            "first_hit_ts_s": first_hit_ts_s, "last_hit_ts_s": last_hit_ts_s,
            "break_reason": break_reason or "",
            "validation_mode": mode,
            "in_actual_watchlist": in_actual_watchlist,
            "in_shadow_warmup": in_shadow_warmup,
            "shadow_rank": shadow_rank,
            "config_hash": config_hash or "",
            "config_hash_schema": config_hash_schema or "trading_cfg_v1",
            "code_version": code_version or _CODE_VERSION,
            "metrics": metrics, "observed_ts_s": observed_ts_s,
        }
        if self._buffer_write("record_warmup_episode_event", payload):
            return None
        try:
            with self._lock:
                cur = self._conn.execute(
                    """
                    INSERT INTO warmup_episode_events(
                        event_ts_s,observed_ts_s,symbol,kind,peak_vol,episode_low,
                        cont_hits,peak_resets,cascade_level,warmup_escalated,
                        first_hit_ts_s,last_hit_ts_s,break_reason,validation_mode,
                        in_actual_watchlist,in_shadow_warmup,shadow_rank,
                        config_hash,config_hash_schema,code_version,
                        research_schema_version,metrics_json
                    ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    """,
                    (
                        float(event_ts_s), observed_ts_s, symbol, kind,
                        peak_vol, episode_low, cont_hits, peak_resets, cascade_level,
                        1 if warmup_escalated else 0,
                        first_hit_ts_s, last_hit_ts_s, break_reason or "", mode,
                        None if in_actual_watchlist is None else (1 if in_actual_watchlist else 0),
                        None if in_shadow_warmup is None else (1 if in_shadow_warmup else 0),
                        shadow_rank,
                        config_hash or "", config_hash_schema or "trading_cfg_v1",
                        code_version or _CODE_VERSION, _RESEARCH_SCHEMA_VERSION,
                        json.dumps(metrics or {}, ensure_ascii=False, default=str),
                    ),
                )
                self._conn.commit()
                return cur.lastrowid
        except Exception as exc:
            log.debug(f"warmup episode 事件写入失败: {exc}")
            self._raise_in_writer(exc)
            return None

    def query_warmup_episode_events(
        self,
        *,
        limit: int = 200,
        symbol: str = "",
        kind: str = "",
        validation_mode: str = "",
        config_hash: str = "",
        code_version: str = "",
        from_ts_s: Optional[float] = None,
        to_ts_s: Optional[float] = None,
    ) -> list[dict]:
        """只读查询预选 episode 事件（供 dashboard）。"""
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
        if from_ts_s is not None:
            clauses.append("event_ts_s>=?")
            args.append(float(from_ts_s))
        if to_ts_s is not None:
            clauses.append("event_ts_s<=?")
            args.append(float(to_ts_s))
        limit = max(1, min(int(limit), 2000))
        sql = (
            "SELECT * FROM warmup_episode_events WHERE "
            + " AND ".join(clauses)
            + " ORDER BY event_ts_s DESC, id DESC LIMIT ?"
        )
        args.append(limit)
        try:
            with self._lock:
                cur = self._conn.execute(sql, args)
                col_names = [c[0] for c in cur.description]
                rows = cur.fetchall()
            out = []
            for row in rows:
                item = dict(zip(col_names, row))
                raw = item.get("metrics_json") or "{}"
                try:
                    item["metrics"] = json.loads(raw)
                except Exception:
                    item["metrics"] = {}
                out.append(item)
            return out
        except Exception as exc:
            log.debug(f"warmup episode 查询失败: {exc}")
            return []

    _WALL_EVENT_COLUMNS = (
        "ts_s", "symbol", "side", "price", "event_kind", "peak_notional",
        "flicker_n", "fate", "bounce_high", "opposite_follow", "mid_price",
        "pool_source", "in_crash", "warmup_rank", "feature_version",
        "config_hash", "config_hash_schema", "code_version", "details_json",
    )

    def record_pool_crowd_observation(
        self,
        *,
        symbol: str,
        fetched_ts_s: float,
        pool_source: str,
        points: list[dict],
        summary: dict,
        feature_version: str,
    ) -> int:
        """预选池合约结构：保存一次拉取摘要，并按时间戳去重原始点。"""
        self._refresh_emergency_disk_guard()
        if not symbol or self._emergency_write_pause_reason:
            return 0
        if self._buffer_write("record_pool_crowd_observation", {
            key: value for key, value in locals().items() if key != "self"
        }):
            return 0
        clean_points: list[tuple] = []
        for point in points or []:
            if not isinstance(point, dict):
                continue
            try:
                metric = str(point.get("metric") or "")
                period = str(point.get("period") or "")
                source_ts_ms = int(point.get("source_ts_ms") or 0)
                value = float(point.get("value"))
            except (TypeError, ValueError):
                continue
            if not metric or not period or source_ts_ms <= 0:
                continue
            clean_points.append((
                symbol, metric, period, source_ts_ms, value,
                float(fetched_ts_s), feature_version,
            ))
        try:
            with self._lock:
                self._conn.execute(
                    """
                    INSERT INTO pool_crowd_fetches(
                        fetched_ts_s,symbol,pool_source,feature_version,fetch_ok,
                        success_metrics_json,failed_metrics_json,summary_json
                    ) VALUES(?,?,?,?,?,?,?,?)
                    """,
                    (
                        float(fetched_ts_s), symbol, pool_source, feature_version,
                        int(bool(summary.get("crowd_fetch_ok"))),
                        json.dumps(summary.get("crowd_success_metrics") or [], ensure_ascii=False),
                        json.dumps(summary.get("crowd_failed_metrics") or [], ensure_ascii=False),
                        json.dumps(summary, ensure_ascii=False, separators=(",", ":"), default=str),
                    ),
                )
                if clean_points:
                    self._conn.executemany(
                        """
                        INSERT INTO pool_crowd_series(
                            symbol,metric,period,source_ts_ms,value,fetched_ts_s,feature_version
                        ) VALUES(?,?,?,?,?,?,?)
                        ON CONFLICT(symbol,metric,period,source_ts_ms) DO UPDATE SET
                            value=excluded.value,
                            fetched_ts_s=excluded.fetched_ts_s,
                            feature_version=excluded.feature_version
                        """,
                        clean_points,
                    )
                self._conn.commit()
            return len(clean_points)
        except Exception as exc:
            log.debug(f"池合约结构写入失败(忽略): {exc}")
            self._raise_in_writer(exc)
            return 0

    def delete_old_pool_crowd(self, cutoff_ts_s: float, limit: int = 5000) -> int:
        """保留最近 30 天（调用方给 cutoff）；分批删，避免长事务。"""
        batch_limit = max(1, min(int(limit), 5000))
        cutoff_ms = int(float(cutoff_ts_s) * 1000.0)
        with self._lock:
            series_cur = self._conn.execute(
                """
                DELETE FROM pool_crowd_series
                WHERE rowid IN (
                    SELECT rowid FROM pool_crowd_series
                    WHERE source_ts_ms < ? ORDER BY source_ts_ms ASC LIMIT ?
                )
                """,
                (cutoff_ms, batch_limit),
            )
            fetch_cur = self._conn.execute(
                """
                DELETE FROM pool_crowd_fetches
                WHERE id IN (
                    SELECT id FROM pool_crowd_fetches
                    WHERE fetched_ts_s < ? ORDER BY id ASC LIMIT ?
                )
                """,
                (float(cutoff_ts_s), batch_limit),
            )
            self._conn.commit()
            return max(0, int(series_cur.rowcount or 0)) + max(0, int(fetch_cur.rowcount or 0))

    def query_pool_crowd_series(
        self,
        symbol: str,
        *,
        metric: str = "",
        since_ts_s: float = 0.0,
        limit: int = 5000,
    ) -> list[dict]:
        """研究查询入口；不参与交易。"""
        sql = (
            "SELECT symbol,metric,period,source_ts_ms,value,fetched_ts_s,feature_version "
            "FROM pool_crowd_series WHERE symbol=? AND source_ts_ms>=?"
        )
        params: list = [symbol, int(float(since_ts_s or 0.0) * 1000.0)]
        if metric:
            sql += " AND metric=?"
            params.append(metric)
        sql += " ORDER BY source_ts_ms ASC, metric ASC LIMIT ?"
        params.append(max(1, min(int(limit), 20_000)))
        with self._lock:
            cur = self._conn.execute(sql, params)
            cols = [item[0] for item in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]

    def record_wall_events(self, events: list[dict]) -> int:
        """墙事件账本；禁止写入原始 bids/asks。失败不影响交易。"""
        self._refresh_emergency_disk_guard()
        if not events or self._emergency_write_pause_reason:
            return 0
        rows = []
        for event in events:
            if not isinstance(event, dict):
                continue
            details = event.get("details") or event.get("details_json") or {}
            if isinstance(details, str):
                details_json = details
            else:
                safe = {
                    key: value for key, value in dict(details).items()
                    if key not in {"bids", "asks", "book", "depth", "raw"}
                }
                details_json = json.dumps(safe, separators=(",", ":"), ensure_ascii=False)
            rows.append(tuple(
                details_json if column == "details_json" else event.get(column)
                for column in self._WALL_EVENT_COLUMNS
            ))
        if not rows:
            return 0
        placeholders = ",".join("?" for _ in self._WALL_EVENT_COLUMNS)
        columns_sql = ",".join(self._WALL_EVENT_COLUMNS)
        with self._lock:
            self._conn.executemany(
                f"INSERT INTO wall_events({columns_sql}) VALUES({placeholders})",
                rows,
            )
            self._conn.commit()
        return len(rows)

    @staticmethod
    def _wall_event_payload(events: list[dict]) -> tuple[bytes, list[dict]]:
        """墙事件压缩块的稳定 JSON；过滤原始盘口键。"""
        clean: list[dict] = []
        for event in events or []:
            if not isinstance(event, dict):
                continue
            row = dict(event)
            details = row.get("details") or row.pop("details_json", None) or {}
            if isinstance(details, str):
                try:
                    details = json.loads(details)
                except Exception:
                    details = {}
            row["details"] = {
                key: value for key, value in dict(details).items()
                if key not in {"bids", "asks", "book", "depth", "raw"}
            }
            clean.append(row)
        raw = json.dumps(clean, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        return raw, clean

    def record_wall_event_block(self, events: list[dict]) -> int:
        """v5 墙事件按批压缩；新采集不再逐行放大 SQLite 索引。"""
        self._refresh_emergency_disk_guard()
        if not events or self._emergency_write_pause_reason:
            return 0
        raw, clean = self._wall_event_payload(events)
        if not clean:
            return 0
        payload = zlib.compress(raw, 3)
        ts_values = [float(row.get("ts_s") or 0.0) for row in clean]
        first = clean[0]
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO wall_event_blocks(
                    start_ts_s,end_ts_s,event_count,feature_version,config_hash,
                    config_hash_schema,code_version,codec,raw_bytes,compressed_bytes,payload
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    min(ts_values), max(ts_values), len(clean),
                    str(first.get("feature_version") or ""),
                    str(first.get("config_hash") or ""),
                    str(first.get("config_hash_schema") or ""),
                    str(first.get("code_version") or ""),
                    "zlib-json-v1", len(raw), len(payload), sqlite3.Binary(payload),
                ),
            )
            self._conn.commit()
        return len(clean)

    def query_wall_event_blocks(
        self, symbol: str = "", *, since_ts_s: float = 0.0, limit: int = 2000,
    ) -> list[dict]:
        """解压 v5 事件块；有 symbol 时在内存过滤，查询入口仍有限额。"""
        cap = max(1, min(int(limit), 20_000))
        with self._lock:
            rows = self._conn.execute(
                "SELECT payload FROM wall_event_blocks WHERE end_ts_s>=? ORDER BY id ASC",
                (float(since_ts_s or 0.0),),
            ).fetchall()
        out: list[dict] = []
        for (payload,) in rows:
            try:
                items = json.loads(zlib.decompress(bytes(payload)).decode("utf-8"))
            except Exception:
                continue
            for item in items if isinstance(items, list) else []:
                if float(item.get("ts_s") or 0.0) < float(since_ts_s or 0.0):
                    continue
                if symbol and str(item.get("symbol") or "") != symbol:
                    continue
                out.append(item)
                if len(out) >= cap:
                    return out
        return out

    def record_wall_bar_block(self, bars: list[dict]) -> int:
        self._refresh_emergency_disk_guard()
        clean = [dict(row) for row in (bars or []) if isinstance(row, dict)]
        if not clean or self._emergency_write_pause_reason:
            return 0
        raw = json.dumps(clean, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        payload = zlib.compress(raw, 3)
        ts_values = [float(row.get("ts_s") or 0.0) for row in clean]
        feature = str(clean[0].get("feature_version") or "")
        with self._lock:
            self._conn.execute(
                "INSERT INTO wall_bar_blocks_1s(start_ts_s,end_ts_s,bar_count,feature_version,codec,raw_bytes,compressed_bytes,payload) VALUES(?,?,?,?,?,?,?,?)",
                (min(ts_values), max(ts_values), len(clean), feature, "zlib-json-v1", len(raw), len(payload), sqlite3.Binary(payload)),
            )
            self._conn.commit()
        return len(clean)

    def record_wall_raw_frame_block(self, block: dict) -> int:
        """保存事件原始窗的二进制帧块；payload 已是长度前缀帧串。"""
        self._refresh_emergency_disk_guard()
        raw = bytes((block or {}).get("payload") or b"")
        if not raw or self._emergency_write_pause_reason:
            return 0
        payload = zlib.compress(raw, 3)
        with self._lock:
            self._conn.execute(
                """
                INSERT OR IGNORE INTO wall_raw_frame_blocks(
                    capture_id,symbol,event_kind,event_ts_s,phase,start_ts_s,end_ts_s,
                    frame_count,feature_version,codec,raw_bytes,compressed_bytes,payload
                ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    str(block.get("capture_id") or ""), str(block.get("symbol") or ""),
                    str(block.get("event_kind") or ""), float(block.get("event_ts_s") or 0.0),
                    str(block.get("phase") or ""), block.get("start_ts_s"), block.get("end_ts_s"),
                    int(block.get("frame_count") or 0), str(block.get("feature_version") or ""),
                    "zlib-bin-v1", len(raw), len(payload), sqlite3.Binary(payload),
                ),
            )
            self._conn.commit()
        return int(block.get("frame_count") or 0)

    def delete_old_wall_blocks(
        self, event_cutoff_ts_s: float, bar_cutoff_ts_s: float,
        raw_cutoff_ts_s: Optional[float] = None,
        limit_per_table: int = 5000,
    ) -> dict:
        """分批清理旧块，避免一次大 DELETE 长时间占锁。"""
        batch_limit = max(1, min(int(limit_per_table), 50_000))
        deleted: dict[str, int] = {}
        with self._lock:
            for table, cutoff in (
                ("wall_event_blocks", event_cutoff_ts_s),
                ("wall_bar_blocks_1s", bar_cutoff_ts_s),
                ("wall_raw_frame_blocks", raw_cutoff_ts_s if raw_cutoff_ts_s is not None else bar_cutoff_ts_s),
            ):
                cur = self._conn.execute(
                    f"""
                    DELETE FROM {table}
                    WHERE rowid IN (
                        SELECT rowid FROM {table}
                        WHERE end_ts_s IS NOT NULL AND end_ts_s<?
                        ORDER BY end_ts_s ASC LIMIT ?
                    )
                    """,
                    (float(cutoff), batch_limit),
                )
                deleted[table] = max(0, int(cur.rowcount or 0))
            self._conn.commit()
        return deleted

    def delete_old_wall_events(self, cutoff_ts_s: float, limit: int = 5000) -> int:
        batch_limit = max(1, min(int(limit), 50_000))
        with self._lock:
            cur = self._conn.execute(
                """
                DELETE FROM wall_events
                WHERE id IN (
                    SELECT id FROM wall_events
                    ORDER BY id ASC LIMIT ?
                )
                AND ts_s < ?
                """,
                (batch_limit, float(cutoff_ts_s)),
            )
            self._conn.commit()
            return max(0, int(cur.rowcount or 0))

    def query_wall_events(self, symbol: str = "", *, since_ts_s: float = 0.0, limit: int = 200) -> list[dict]:
        sql = (
            "SELECT ts_s,symbol,side,price,event_kind,peak_notional,flicker_n,fate,"
            "bounce_high,opposite_follow,mid_price,pool_source,in_crash,warmup_rank,"
            "feature_version,details_json FROM wall_events WHERE ts_s>=?"
        )
        params: list = [float(since_ts_s or 0)]
        if symbol:
            sql += " AND symbol=?"
            params.append(symbol)
        sql += " ORDER BY ts_s ASC, id ASC LIMIT ?"
        params.append(max(1, min(int(limit), 2000)))
        with self._lock:
            cur = self._conn.execute(sql, params)
            cols = [d[0] for d in cur.description]
            rows = []
            for raw in cur.fetchall():
                item = dict(zip(cols, raw))
                try:
                    item["details"] = json.loads(item.get("details_json") or "{}")
                except Exception:
                    item["details"] = {}
                rows.append(item)
            return rows

    def _ensure_paper_micro_book_source(self) -> None:
        """存量库加 book_source 列并换唯一键。不改采集合同、不丢旧事件。"""
        cols = {
            str(row[1])
            for row in self._conn.execute("PRAGMA table_info(paper_micro_events)")
        }
        if "book_source" not in cols:
            self._conn.execute(
                "ALTER TABLE paper_micro_events "
                "ADD COLUMN book_source TEXT NOT NULL DEFAULT 'paper'"
            )
        if "execution_observed_ts_s" not in cols:
            self._conn.execute(
                "ALTER TABLE paper_micro_events "
                "ADD COLUMN execution_observed_ts_s REAL"
            )
        self._conn.execute(
            "DROP INDEX IF EXISTS idx_paper_micro_event_identity_epoch"
        )
        # path_complete has three independent origins (fill / signal / reject).
        # Its existing event_id includes variant; the old secondary key erased
        # that distinction, silently ignored inserts, then retried forever.
        # Keep every existing row and the event_id primary key unchanged.
        self._conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS "
            "idx_paper_micro_event_identity_epoch_v3 "
            "ON paper_micro_events("
            "book_source,candidate_id,event_kind,scheduled_offset_s,"
            "collection_started_ts_s) WHERE event_kind <> 'path_complete'"
        )
        self._conn.execute(
            "DROP INDEX IF EXISTS idx_paper_micro_event_identity_epoch_v2"
        )

    def record_paper_micro_event(self, event: dict) -> int:
        """异步旁路写事件；返回值只表示同步直写结果，不代表已入队。"""
        if not isinstance(event, dict) or not event.get("event_id"):
            return 0
        if self._buffer_write("record_paper_micro_event", {"event": dict(event)}):
            return 0
        return self._record_paper_micro_event_now(event)

    def record_paper_micro_event_confirmed(self, event: dict) -> int:
        """同步提交稀有事件；调用方只有拿到 1 才能启动 episode。"""
        if not isinstance(event, dict) or not event.get("event_id"):
            return 0
        return self._record_paper_micro_event_now(event)

    def _record_paper_micro_event_now(self, event: dict) -> int:
        self._refresh_emergency_disk_guard()
        if self._emergency_write_pause_reason:
            self._writer_last_error = (
                f"paper_micro_event:{self._emergency_write_pause_reason}"
            )
            self._raise_in_writer(RuntimeError(self._writer_last_error))
            return 0
        item = dict(event)
        item.setdefault("book_source", "paper")
        columns = (
            "event_id", "candidate_id", "discovery_id", "book_source", "strategy", "symbol",
            "event_kind", "event_ts_s", "capture_started_ts_s",
            "capture_completed_ts_s", "scheduled_offset_s", "actual_offset_s",
            "open_event_id", "source_event_id", "reference_price", "entry_price", "exit_price",
            "pnl_return_ratio", "pnl_usdt", "reason", "impact_score_A", "b_final",
            "signal_strength_S", "gate_ts_s", "fill_ts_s", "execution_observed_ts_s",
            "position_opened_ts_s",
            "trade_frame_observed_ts_s", "book_observed_ts_s", "crowd_fetched_ts_s",
            "fill_book_snapshot_id", "fill_source", "fill_model", "fill_fallback_used",
            "gross_pnl_return_ratio", "net_pnl_return_ratio", "net_pnl_usdt",
            "fees_usdt", "config_hash_schema", "config_hash", "code_version",
            "collection_started_ts_s", "snapshot_schema", "source_manifest_hash",
            "book_snapshot_id", "wall_scan_id", "crowd_bundle_id", "snapshot_json",
            "quality_json", "source_manifest_json", "event_payload_json", "recorded_ts_s",
        )
        placeholders = ",".join("?" for _ in columns)
        try:
            with self._lock:
                cur = self._conn.execute(
                    f"INSERT OR IGNORE INTO paper_micro_events({','.join(columns)}) "
                    f"VALUES({placeholders})",
                    tuple(item.get(column) for column in columns),
                )
                self._conn.commit()
                return max(0, int(cur.rowcount or 0))
        except Exception as exc:
            self._writer_last_error = f"paper_micro_event:{exc}"
            self._raise_in_writer(exc)
            return 0

    def record_paper_micro_bars(self, bars: list[dict]) -> int:
        """批量 upsert episode 的紧凑 1 秒基础条。"""
        rows_in = [dict(row) for row in (bars or []) if row.get("event_id")]
        if not rows_in:
            return 0
        if self._buffer_write("record_paper_micro_bars", {"bars": rows_in}):
            return 0
        self._refresh_emergency_disk_guard()
        if self._emergency_write_pause_reason:
            self._writer_last_error = (
                f"paper_micro_bars:{self._emergency_write_pause_reason}"
            )
            self._raise_in_writer(RuntimeError(self._writer_last_error))
            return 0
        columns = (
            "event_id", "candidate_id", "discovery_id", "symbol", "episode_kind",
            "episode_event_ts_s", "bucket_ts_s", "open_price", "high_price",
            "low_price", "close_price", "aggressive_buy_notional_usdt",
            "aggressive_sell_notional_usdt", "aggressive_buy_qty",
            "aggressive_sell_qty", "trade_count", "buy_trade_count",
            "sell_trade_count", "buy_top5_notional_usdt",
            "sell_top5_notional_usdt", "buy_max_notional_usdt",
            "sell_max_notional_usdt", "first_event_ts_ms", "last_event_ts_ms",
            "max_gap_ms", "has_trade", "feed_status", "stream_gap_flag",
            "source_feature_version", "recorded_ts_s",
        )
        update_columns = [name for name in columns if name not in {"event_id", "bucket_ts_s"}]
        sql = (
            f"INSERT INTO paper_micro_bars_1s({','.join(columns)}) "
            f"VALUES({','.join('?' for _ in columns)}) "
            "ON CONFLICT(event_id,bucket_ts_s) DO UPDATE SET "
            + ",".join(f"{name}=excluded.{name}" for name in update_columns)
        )
        try:
            with self._lock:
                self._conn.executemany(
                    sql,
                    [tuple(row.get(column) for column in columns) for row in rows_in],
                )
                self._conn.commit()
            return len(rows_in)
        except Exception as exc:
            self._writer_last_error = f"paper_micro_bars:{exc}"
            self._raise_in_writer(exc)
            return 0

    def delete_old_paper_micro_bars(self, cutoff_bucket_ts_s: float, limit: int = 5000) -> int:
        batch_limit = max(1, min(int(limit), 5000))
        with self._lock:
            cur = self._conn.execute(
                """
                DELETE FROM paper_micro_bars_1s
                WHERE rowid IN (
                    SELECT rowid FROM paper_micro_bars_1s
                    WHERE bucket_ts_s < ? ORDER BY bucket_ts_s ASC LIMIT ?
                )
                """,
                (int(cutoff_bucket_ts_s), batch_limit),
            )
            self._conn.commit()
            return max(0, int(cur.rowcount or 0))

    def record_paper_micro_episode(self, episode: dict) -> int:
        """持久化活动1秒采样episode，使主进程重启后可恢复剩余窗口。"""
        if not isinstance(episode, dict) or not episode.get("event_id"):
            return 0
        if self._buffer_write("record_paper_micro_episode", {"episode": dict(episode)}):
            return 0
        now = time.time()
        columns = (
            "event_id", "candidate_id", "discovery_id", "symbol", "episode_kind",
            "collection_started_ts_s", "normalizer_json", "event_ts_s",
            "reference_price", "expected_start_ts_s",
            "expected_end_ts_s", "last_written_ts_s", "status", "restart_count",
            "actual_bar_count", "expected_bar_count", "missing_bar_count",
            "trade_bar_count", "zero_trade_bar_count", "disconnected_bar_count",
            "unobserved_bar_count", "max_gap_s",
            "outcome_json", "created_ts_s", "updated_ts_s", "completed_ts_s",
        )
        row = dict(episode)
        row.setdefault("status", "active")
        row.setdefault("normalizer_json", "{}")
        row.setdefault("restart_count", 0)
        row.setdefault("actual_bar_count", 0)
        row.setdefault("expected_bar_count", 0)
        row.setdefault("missing_bar_count", 0)
        row.setdefault("trade_bar_count", 0)
        row.setdefault("zero_trade_bar_count", 0)
        row.setdefault("disconnected_bar_count", 0)
        row.setdefault("unobserved_bar_count", 0)
        row.setdefault("outcome_json", "{}")
        row.setdefault("created_ts_s", now)
        row["updated_ts_s"] = now
        updates = [name for name in columns if name not in {"event_id", "created_ts_s"}]
        sql = (
            f"INSERT INTO paper_micro_episodes({','.join(columns)}) "
            f"VALUES({','.join('?' for _ in columns)}) "
            "ON CONFLICT(event_id) DO UPDATE SET "
            + ",".join(f"{name}=excluded.{name}" for name in updates)
        )
        try:
            with self._lock:
                self._conn.execute(sql, tuple(row.get(name) for name in columns))
                self._conn.commit()
            return 1
        except Exception as exc:
            self._writer_last_error = f"paper_micro_episode:{exc}"
            self._raise_in_writer(exc)
            return 0

    def load_active_paper_micro_episodes(self) -> list[dict]:
        cutover = float(self.paper_micro_cutover_ts_s() or 0.0)
        with self._lock:
            cur = self._conn.execute(
                "SELECT * FROM paper_micro_episodes WHERE status='active' "
                "AND COALESCE(collection_started_ts_s,0)>=? "
                "ORDER BY event_ts_s ASC",
                (cutover,),
            )
            columns = [item[0] for item in cur.description]
            return [dict(zip(columns, row)) for row in cur.fetchall()]

    def paper_micro_episode_status(self, event_id: str) -> str:
        if not event_id:
            return ""
        with self._lock:
            row = self._conn.execute(
                "SELECT status FROM paper_micro_episodes WHERE event_id=? "
                "ORDER BY updated_ts_s DESC LIMIT 1",
                (str(event_id),),
            ).fetchone()
        return str(row[0] or "") if row else ""

    def complete_paper_micro_episode(
        self, event_id: str, *, outcome: dict | None = None,
    ) -> int:
        """按已落1秒条计算覆盖并关闭episode；不伪造缺失秒。"""
        if not event_id:
            return 0
        if self._buffer_write("complete_paper_micro_episode", {
            "event_id": str(event_id), "outcome": dict(outcome or {}),
        }):
            return 0
        with self._lock:
            ep = self._conn.execute(
                "SELECT expected_start_ts_s,expected_end_ts_s FROM paper_micro_episodes "
                "WHERE event_id=?", (str(event_id),),
            ).fetchone()
            if ep is None:
                return 0
            start, end = int(ep[0]), int(ep[1])
            bars = [
                (int(row[0]), int(row[1] or 0), str(row[2] or ""))
                for row in self._conn.execute(
                    "SELECT bucket_ts_s,has_trade,feed_status FROM paper_micro_bars_1s "
                    "WHERE event_id=? AND bucket_ts_s BETWEEN ? AND ? "
                    "ORDER BY bucket_ts_s",
                    (str(event_id), start, end),
                ).fetchall()
            ]
            expected = max(0, end - start + 1)
            max_gap = 0
            previous = start - 1
            for ts_s, _has_trade, _feed_status in bars:
                max_gap = max(max_gap, ts_s - previous - 1)
                previous = ts_s
            max_gap = max(max_gap, end - previous)
            cur = self._conn.execute(
                "UPDATE paper_micro_episodes SET status='completed',actual_bar_count=?,"
                "expected_bar_count=?,missing_bar_count=?,trade_bar_count=?,"
                "zero_trade_bar_count=?,disconnected_bar_count=?,unobserved_bar_count=?,"
                "max_gap_s=?,outcome_json=?,updated_ts_s=?,completed_ts_s=? WHERE event_id=?",
                (
                    len(bars), expected, max(0, expected - len(bars)),
                    sum(1 for _, has_trade, _ in bars if has_trade),
                    sum(1 for _, has_trade, status in bars if not has_trade and status == "connected"),
                    sum(1 for _, _, status in bars if status == "disconnected"),
                    sum(1 for _, _, status in bars if status == "unobserved"),
                    max_gap,
                    json.dumps(outcome or {}, ensure_ascii=False, separators=(",", ":")),
                    time.time(), time.time(), str(event_id),
                ),
            )
            self._conn.commit()
            return max(0, int(cur.rowcount or 0))

    def query_paper_micro_bars(
        self, event_id: str, *, start_ts_s: int, end_ts_s: int,
    ) -> list[dict]:
        if not event_id:
            return []
        with self._lock:
            cur = self._conn.execute(
                "SELECT * FROM paper_micro_bars_1s WHERE event_id=? "
                "AND bucket_ts_s BETWEEN ? AND ? ORDER BY bucket_ts_s",
                (str(event_id), int(start_ts_s), int(end_ts_s)),
            )
            columns = [item[0] for item in cur.description]
            return [dict(zip(columns, row)) for row in cur.fetchall()]

    @staticmethod
    def _decode_paper_micro_row(columns: list[str], raw) -> dict:
        row = dict(zip(columns, raw))
        for source, target in (
            ("snapshot_json", "snapshot"),
            ("quality_json", "quality"),
            ("source_manifest_json", "source_manifest"),
            ("event_payload_json", "event_payload"),
        ):
            try:
                parsed = json.loads(row.get(source) or "{}")
            except Exception:
                parsed = {}
            row[target] = parsed if isinstance(parsed, dict) else {}
        return row

    def query_paper_micro_events(
        self,
        *,
        event_kind: str = "",
        candidate_id: str = "",
        event_id: str = "",
        book_source: str = "",
        limit: int = 100,
        ascending: bool = False,
        current_epoch: bool = True,
    ) -> list[dict]:
        sql = "SELECT * FROM paper_micro_events WHERE 1=1"
        params: list[object] = []
        if current_epoch:
            sql += " AND COALESCE(collection_started_ts_s,0)>=?"
            params.append(float(self.paper_micro_cutover_ts_s() or 0.0))
        if event_kind:
            sql += " AND event_kind=?"
            params.append(str(event_kind))
        if candidate_id:
            sql += " AND candidate_id=?"
            params.append(str(candidate_id))
        if event_id:
            sql += " AND event_id=?"
            params.append(str(event_id))
        if book_source:
            sql += " AND COALESCE(book_source,'paper')=?"
            params.append(str(book_source))
        sql += " ORDER BY event_ts_s " + ("ASC" if ascending else "DESC") + ", recorded_ts_s " + (
            "ASC" if ascending else "DESC"
        ) + " LIMIT ?"
        params.append(max(1, min(int(limit), 5000)))
        with self._lock:
            cur = self._conn.execute(sql, params)
            columns = [item[0] for item in cur.description]
            return [self._decode_paper_micro_row(columns, raw) for raw in cur.fetchall()]

    def paper_micro_event_exists(self, event_id: str) -> bool:
        if not event_id:
            return False
        with self._lock:
            return self._conn.execute(
                "SELECT 1 FROM paper_micro_events WHERE event_id=?", (str(event_id),),
            ).fetchone() is not None

    def paper_micro_event_for_epoch(
        self, candidate_id: str, *, event_kinds: tuple[str, ...],
        collection_started_ts_s: float,
    ) -> Optional[str]:
        kinds = tuple(str(kind) for kind in event_kinds if kind)
        if not candidate_id or not kinds:
            return None
        placeholders = ",".join("?" for _ in kinds)
        with self._lock:
            row = self._conn.execute(
                f"SELECT event_id FROM paper_micro_events WHERE candidate_id=? "
                f"AND event_kind IN ({placeholders}) "
                "AND COALESCE(book_source,'paper')='paper' "
                "AND ABS(COALESCE(collection_started_ts_s,0)-?)<0.001 "
                "ORDER BY recorded_ts_s DESC LIMIT 1",
                (str(candidate_id), *kinds, float(collection_started_ts_s)),
            ).fetchone()
        return str(row[0]) if row and row[0] else None

    def paper_micro_cutover_ts_s(self) -> Optional[float]:
        with self._lock:
            row = self._conn.execute(
                "SELECT value_json FROM paper_micro_meta WHERE key='cutover_ts_s'"
            ).fetchone()
        if row is None:
            return None
        try:
            return float(json.loads(row[0]))
        except (TypeError, ValueError, json.JSONDecodeError):
            return None

    def summarize_paper_micro_exits(
        self, *, book_source: str = "paper", since_event_ts: float | None = None,
    ) -> dict:
        cutover = float(self.paper_micro_cutover_ts_s() or 0.0)
        source = str(book_source or "paper")
        scope = float(since_event_ts) if since_event_ts is not None else cutover
        scope_column = "event_ts_s" if since_event_ts is not None else "collection_started_ts_s"
        with self._lock:
            row = self._conn.execute(
                f"""
                SELECT COUNT(*),
                       SUM(CASE WHEN COALESCE(pnl_usdt,0)>0 THEN 1 ELSE 0 END),
                       COALESCE(SUM(pnl_usdt),0),
                       COALESCE(SUM(net_pnl_usdt),0),
                       SUM(CASE WHEN COALESCE(net_pnl_usdt,0)>0 THEN 1 ELSE 0 END),
                       COUNT(net_pnl_usdt)
                FROM paper_micro_events WHERE event_kind='exit'
                  AND COALESCE({scope_column},0)>=?
                  AND COALESCE(book_source,'paper')=?
                """, (scope, source),
            ).fetchone()
        return {
            "close_count": int((row or (0, 0, 0, 0, 0))[0] or 0),
            "win_count": int((row or (0, 0, 0, 0, 0))[1] or 0),
            "realized_pnl_usdt": round(
                float((row or (0, 0, 0, 0, 0))[2] or 0.0), 6,
            ),
            "net_realized_pnl_usdt": round(
                float((row or (0, 0, 0, 0, 0))[3] or 0.0), 6,
            ),
            "net_win_count": int((row or (0, 0, 0, 0, 0))[4] or 0),
            "labeled_close_count": int(row[5] or 0) if row else 0,
            "unlabeled_close_count": int(row[0] - row[5]) if row else 0,
        }

    def paper_micro_album_version(self) -> str:
        with self._lock:
            row = self._conn.execute(
                "SELECT value_json FROM paper_micro_meta WHERE key='album_version'"
            ).fetchone()
        if row is None:
            return ""
        try:
            return str(json.loads(row[0]) or "")
        except (TypeError, ValueError, json.JSONDecodeError):
            return ""

    def paper_micro_album_epoch_ts_s(self) -> float:
        with self._lock:
            row = self._conn.execute(
                "SELECT value_json FROM paper_micro_meta WHERE key='last_album_epoch_ts_s'"
            ).fetchone()
        if row is None:
            return 0.0
        try:
            return float(json.loads(row[0]) or 0.0)
        except (TypeError, ValueError, json.JSONDecodeError):
            return 0.0

    def begin_album_epoch(self, *, album_version: str, now_ts: float | None = None) -> float:
        """新开观测台相册纪元。不改 cutover、不 DROP 表。计数认 event_ts_s。"""
        now = float(now_ts if now_ts is not None else time.time())
        version = str(album_version or "").strip() or "live_micro_album_v1"
        with self._lock:
            for key, raw in (
                ("album_version", json.dumps(version)),
                ("last_album_epoch_ts_s", json.dumps(now)),
            ):
                self._conn.execute(
                    "INSERT INTO paper_micro_meta(key,value_json,updated_ts_s) VALUES(?,?,?) "
                    "ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,"
                    "updated_ts_s=excluded.updated_ts_s",
                    (key, raw, now),
                )
            self._conn.commit()
        return now

    def paper_micro_bar_count(
        self, *, book_source: str = "", since_event_ts: float | None = None,
    ) -> int:
        """1 秒条数。since_event_ts 按事件时间；否则按采集 cutover。"""
        if since_event_ts is not None:
            sql = (
                "SELECT COUNT(*) FROM paper_micro_bars_1s b WHERE EXISTS("
                "SELECT 1 FROM paper_micro_events e WHERE e.event_id=b.event_id "
                "AND COALESCE(e.event_ts_s,0)>=?"
            )
            params: list[object] = [float(since_event_ts)]
        else:
            cutover = float(self.paper_micro_cutover_ts_s() or 0.0)
            sql = (
                "SELECT COUNT(*) FROM paper_micro_bars_1s b WHERE EXISTS("
                "SELECT 1 FROM paper_micro_events e WHERE e.event_id=b.event_id "
                "AND COALESCE(e.collection_started_ts_s,0)>=?"
            )
            params = [cutover]
        if book_source:
            sql += " AND COALESCE(e.book_source,'paper')=?"
            params.append(str(book_source))
        sql += ")"
        with self._lock:
            return int(self._conn.execute(sql, params).fetchone()[0] or 0)

    def paper_micro_bar_quality(
        self, *, book_source: str = "", since_event_ts: float | None = None,
    ) -> dict[str, int]:
        """按相册来源统计真实连接、未观测和断流秒；不把填充秒算成实采。"""
        if since_event_ts is not None:
            scope_column = "event_ts_s"
            scope = float(since_event_ts)
        else:
            scope_column = "collection_started_ts_s"
            scope = float(self.paper_micro_cutover_ts_s() or 0.0)
        sql = (
            "SELECT COUNT(*),COALESCE(SUM(b.has_trade),0),"
            "COALESCE(SUM(CASE WHEN b.feed_status='connected' THEN 1 ELSE 0 END),0),"
            "COALESCE(SUM(CASE WHEN b.has_trade=0 AND b.feed_status='connected' THEN 1 ELSE 0 END),0),"
            "COALESCE(SUM(CASE WHEN b.feed_status='disconnected' THEN 1 ELSE 0 END),0),"
            "COALESCE(SUM(CASE WHEN b.feed_status='unobserved' THEN 1 ELSE 0 END),0) "
            "FROM paper_micro_bars_1s b JOIN paper_micro_events e ON e.event_id=b.event_id "
            f"WHERE COALESCE(e.{scope_column},0)>=?"
        )
        params: list[object] = [scope]
        if book_source:
            sql += " AND COALESCE(e.book_source,'paper')=?"
            params.append(str(book_source))
        with self._lock:
            row = self._conn.execute(sql, params).fetchone() or (0, 0, 0, 0, 0, 0)
        return {
            "bar_1s_count": int(row[0] or 0),
            "bar_1s_trade_count": int(row[1] or 0),
            "bar_1s_connected_count": int(row[2] or 0),
            "bar_1s_zero_trade_count": int(row[3] or 0),
            "bar_1s_disconnected_count": int(row[4] or 0),
            "bar_1s_unobserved_count": int(row[5] or 0),
        }

    def paper_micro_kind_counts(
        self, *, book_source: str = "", since_event_ts: float | None = None,
    ) -> dict[str, int]:
        if since_event_ts is not None:
            sql = (
                "SELECT event_kind,COUNT(*) FROM paper_micro_events "
                "WHERE COALESCE(event_ts_s,0)>=?"
            )
            params: list[object] = [float(since_event_ts)]
        else:
            cutover = float(self.paper_micro_cutover_ts_s() or 0.0)
            sql = (
                "SELECT event_kind,COUNT(*) FROM paper_micro_events "
                "WHERE COALESCE(collection_started_ts_s,0)>=?"
            )
            params = [cutover]
        if book_source:
            sql += " AND COALESCE(book_source,'paper')=?"
            params.append(str(book_source))
        sql += " GROUP BY event_kind"
        with self._lock:
            return {
                str(kind): int(count or 0)
                for kind, count in self._conn.execute(sql, params).fetchall()
            }

    def paper_micro_health(self) -> dict:
        cutover = self.paper_micro_cutover_ts_s()
        scope = float(cutover or 0.0)
        with self._lock:
            kinds = {
                str(kind): int(count or 0)
                for kind, count in self._conn.execute(
                    "SELECT event_kind,COUNT(*) FROM paper_micro_events "
                    "WHERE COALESCE(collection_started_ts_s,0)>=? GROUP BY event_kind",
                    (scope,),
                ).fetchall()
            }
            bar_count = int(self._conn.execute(
                "SELECT COUNT(*) FROM paper_micro_bars_1s b WHERE EXISTS("
                "SELECT 1 FROM paper_micro_episodes e WHERE e.event_id=b.event_id "
                "AND e.created_ts_s>=?)", (scope,),
            ).fetchone()[0] or 0)
            bar_quality = self._conn.execute(
                "SELECT COALESCE(SUM(has_trade),0),"
                "COALESCE(SUM(CASE WHEN has_trade=0 AND feed_status='connected' THEN 1 ELSE 0 END),0),"
                "COALESCE(SUM(CASE WHEN feed_status='disconnected' THEN 1 ELSE 0 END),0),"
                "COALESCE(SUM(CASE WHEN feed_status='unobserved' THEN 1 ELSE 0 END),0) "
                "FROM paper_micro_bars_1s b WHERE EXISTS("
                "SELECT 1 FROM paper_micro_episodes e WHERE e.event_id=b.event_id "
                "AND e.created_ts_s>=?)", (scope,),
            ).fetchone()
            recent = self._conn.execute(
                "SELECT event_kind,quality_json,actual_offset_s,scheduled_offset_s "
                "FROM paper_micro_events WHERE COALESCE(collection_started_ts_s,0)>=? "
                "ORDER BY event_ts_s DESC LIMIT 500", (scope,),
            ).fetchall()
            link_row = self._conn.execute(
                """
                SELECT
                  SUM(CASE WHEN e.event_kind IN ('followup','exit','path_complete')
                           AND (e.open_event_id IS NULL OR e.open_event_id='') THEN 1 ELSE 0 END),
                  SUM(CASE WHEN e.event_kind IN ('followup','exit','path_complete')
                           AND e.open_event_id<>'' AND o.event_id IS NULL THEN 1 ELSE 0 END),
                  SUM(CASE WHEN e.fill_book_snapshot_id<>'' AND e.book_snapshot_id<>''
                           AND e.fill_book_snapshot_id<>e.book_snapshot_id THEN 1 ELSE 0 END),
                  SUM(CASE WHEN COALESCE(e.fill_fallback_used,0)=1 THEN 1 ELSE 0 END),
                  SUM(CASE WHEN e.fill_ts_s IS NOT NULL THEN 1 ELSE 0 END),
                  SUM(CASE WHEN e.event_kind='reject_outcome'
                           AND COALESCE(e.source_event_id,'')='' THEN 1 ELSE 0 END),
                  SUM(CASE WHEN e.event_kind='reject_outcome'
                           AND e.source_event_id<>'' AND r.event_id IS NULL THEN 1 ELSE 0 END)
                FROM paper_micro_events e
                LEFT JOIN paper_micro_events o ON o.event_id=e.open_event_id
                LEFT JOIN paper_micro_events r ON r.event_id=e.source_event_id
                WHERE COALESCE(e.collection_started_ts_s,0)>=?
                """, (scope,),
            ).fetchone()
            episode_rows = self._conn.execute(
                "SELECT status,restart_count,actual_bar_count,expected_bar_count,"
                "missing_bar_count,max_gap_s,episode_kind,trade_bar_count,"
                "zero_trade_bar_count,disconnected_bar_count,unobserved_bar_count "
                "FROM paper_micro_episodes "
                "WHERE COALESCE(collection_started_ts_s,0)>=?", (scope,),
            ).fetchall()
            contract_meta = {
                str(key): value
                for key, value in self._conn.execute(
                    "SELECT key,value_json FROM paper_micro_meta WHERE key IN "
                    "('collection_contract_version','previous_contract_version',"
                    "'last_contract_reset_ts_s')"
                ).fetchall()
            }
        stale = missing = eligible = 0
        exclusion_reasons: dict[str, int] = {}
        execution_statuses: dict[str, int] = {}
        offsets: list[float] = []
        group_status: dict[str, dict[str, int]] = {}
        domain_status: dict[str, dict[str, int]] = {}
        for event_kind, quality_raw, actual, scheduled in recent:
            try:
                quality = json.loads(quality_raw or "{}")
            except Exception:
                quality = {}
            groups = quality.get("groups") if isinstance(quality, dict) else {}
            domains = quality.get("domains") if isinstance(quality, dict) else {}
            if int((quality or {}).get("analysis_eligible") or 0):
                eligible += 1
            execution = (
                quality.get("execution") if isinstance(quality, dict) else {}
            )
            if isinstance(execution, dict):
                execution_status = str(execution.get("status") or "")
                if execution_status and execution_status != "not_applicable":
                    execution_statuses[execution_status] = (
                        execution_statuses.get(execution_status, 0) + 1
                    )
            for reason in (quality or {}).get("analysis_exclusion_reasons") or []:
                key = str(reason)
                exclusion_reasons[key] = exclusion_reasons.get(key, 0) + 1
            if isinstance(groups, dict):
                for group, status in groups.items():
                    bucket = group_status.setdefault(str(group), {})
                    bucket[str(status)] = bucket.get(str(status), 0) + 1
                stale += int(groups.get("book") == "stale")
                missing += int(groups.get("book") == "missing")
            if isinstance(domains, dict):
                for domain_name, domain_quality in domains.items():
                    if not isinstance(domain_quality, dict):
                        continue
                    status = str(domain_quality.get("status") or "unknown")
                    bucket = domain_status.setdefault(str(domain_name), {})
                    bucket[status] = bucket.get(status, 0) + 1
            # 计划/实际偏移只对定时跟拍有比较意义；exit 的 actual 是持仓时长。
            if str(event_kind) == "followup":
                try:
                    offsets.append(abs(float(actual or 0) - float(scheduled or 0)))
                except (TypeError, ValueError):
                    pass
        recent_count = len(recent)
        group_complete_rate = {}
        for group, counts in group_status.items():
            applicable = sum(
                count for status, count in counts.items()
                if status != "not_applicable"
            )
            group_complete_rate[group] = (
                int(counts.get("ok") or 0) / applicable if applicable else None
            )
        offsets.sort()

        def percentile(values: list[float], ratio: float) -> Optional[float]:
            if not values:
                return None
            index = min(len(values) - 1, max(0, int(round((len(values) - 1) * ratio))))
            return values[index]

        episode_status: dict[str, int] = {}
        restarted = reject_completed = 0
        coverage_values: list[float] = []
        max_episode_gap = 0
        for (
            status, restart_count, actual, expected, _missing, gap, kind,
            _trade_bars, _zero_bars, _disconnected_bars, _unobserved_bars,
        ) in episode_rows:
            episode_status[str(status)] = episode_status.get(str(status), 0) + 1
            restarted += int(int(restart_count or 0) > 0)
            reject_completed += int(str(kind) == "reject" and str(status) == "completed")
            if int(expected or 0) > 0 and str(status) == "completed":
                coverage_values.append(float(actual or 0) / float(expected))
            max_episode_gap = max(max_episode_gap, int(gap or 0))
        try:
            contract_version = str(json.loads(
                contract_meta.get("collection_contract_version") or '""'
            ))
        except (TypeError, ValueError, json.JSONDecodeError):
            contract_version = ""
        try:
            previous_contract = str(json.loads(
                contract_meta.get("previous_contract_version") or '""'
            ))
        except (TypeError, ValueError, json.JSONDecodeError):
            previous_contract = ""
        try:
            last_contract_reset_ts_s = float(json.loads(
                contract_meta.get("last_contract_reset_ts_s") or "null"
            ))
        except (TypeError, ValueError, json.JSONDecodeError):
            last_contract_reset_ts_s = None
        timed_fills = int((link_row or (0, 0, 0, 0, 0))[4] or 0)
        return {
            "schema": "paper_micro_event_v4",
            "collection_contract_version": contract_version,
            "previous_contract_version": previous_contract,
            "last_contract_reset_ts_s": last_contract_reset_ts_s,
            "cutover_ts_s": cutover,
            "event_count": sum(kinds.values()),
            "event_kinds": kinds,
            "bar_1s_count": bar_count,
            "bar_1s_trade_count": int((bar_quality or (0,))[0] or 0),
            "bar_1s_zero_trade_count": int((bar_quality or (0, 0))[1] or 0),
            "bar_1s_disconnected_count": int((bar_quality or (0, 0, 0))[2] or 0),
            "bar_1s_unobserved_count": int((bar_quality or (0, 0, 0, 0))[3] or 0),
            "book_stale_count_recent": stale,
            "book_missing_count_recent": missing,
            "book_stale_rate_recent": stale / recent_count if recent_count else None,
            "book_missing_rate_recent": missing / recent_count if recent_count else None,
            "offset_abs_error_max_s_recent": max(offsets) if offsets else None,
            "offset_abs_error_p50_s_recent": percentile(offsets, 0.50),
            "offset_abs_error_p95_s_recent": percentile(offsets, 0.95),
            "analysis_eligible_count_recent": eligible,
            "analysis_eligible_rate_recent": eligible / recent_count if recent_count else None,
            "analysis_exclusion_reasons_recent": exclusion_reasons,
            "execution_evidence_status_recent": execution_statuses,
            "missing_open_link_count": int((link_row or (0,))[0] or 0),
            "orphan_open_link_count": int((link_row or (0, 0))[1] or 0),
            "cross_frame_fill_count": int((link_row or (0, 0, 0))[2] or 0),
            "fill_fallback_count": int((link_row or (0, 0, 0, 0))[3] or 0),
            "fill_fallback_rate": (
                int((link_row or (0, 0, 0, 0))[3] or 0) / timed_fills
                if timed_fills else None
            ),
            "missing_reject_source_count": int(
                (link_row or (0, 0, 0, 0, 0, 0))[5] or 0
            ),
            "orphan_reject_source_count": int(
                (link_row or (0, 0, 0, 0, 0, 0, 0))[6] or 0
            ),
            "episode_status": episode_status,
            "episode_restarted_count": restarted,
            "episode_completed_coverage_avg": (
                sum(coverage_values) / len(coverage_values) if coverage_values else None
            ),
            "episode_max_missing_gap_s": max_episode_gap,
            "reject_outcome_completed_count": reject_completed,
            "group_status_recent": group_status,
            "group_complete_rate_recent": group_complete_rate,
            "domain_status_recent": domain_status,
        }

    def record_microstructure_frames(self, frames: list[dict]) -> int:
        """批量写入微观帧；调用方已与实时成交路径隔离。"""
        self._refresh_emergency_disk_guard()
        if not frames or self._emergency_write_pause_reason:
            return 0
        placeholders = ",".join("?" for _ in _MICROSTRUCTURE_FRAME_COLUMNS)
        columns_sql = ",".join(_MICROSTRUCTURE_FRAME_COLUMNS)
        rows = [
            tuple(frame.get(column) for column in _MICROSTRUCTURE_FRAME_COLUMNS)
            for frame in frames
        ]
        with self._lock:
            self._conn.executemany(
                f"INSERT INTO microstructure_frames({columns_sql}) "
                f"VALUES({placeholders})",
                rows,
            )
            self._conn.commit()
        return len(rows)

    def delete_old_periodic_microstructure_frames(
        self, cutoff_recorded_ts_s: float, limit: int = 5000
    ) -> int:
        """分批清理过期周期帧；阶段事件永久保留，不执行 VACUUM。"""
        batch_limit = max(1, min(int(limit), 5000))
        with self._lock:
            cur = self._conn.execute(
                """
                DELETE FROM microstructure_frames
                WHERE id IN (
                    SELECT id FROM microstructure_frames
                    WHERE frame_reason='periodic' AND recorded_ts_s < ?
                    ORDER BY id ASC LIMIT ?
                )
                """,
                (float(cutoff_recorded_ts_s), batch_limit),
            )
            self._conn.commit()
            return max(0, int(cur.rowcount or 0))

    def link_execution(
        self, *, candidate_id: str, order_intent_id: str = "",
        execution_status: str = "", fill_price: Optional[float] = None,
        fee_usdt: Optional[float] = None, slippage_bps: Optional[float] = None,
        exit_reason: str = "", realized_pnl: Optional[float] = None,
        exit_price: Optional[float] = None,
        realized_return_ratio: Optional[float] = None,
        execution_method: str = "", position_origin: str = "",
        portfolio_risk_action: str = "", portfolio_risk: Optional[dict] = None,
        event_ts_s: Optional[float] = None,
        execution_phase: str = "",
        exchange_fill_ts_s: Optional[float] = None,
    ) -> int:
        """把真实执行/退出结果回填；entry/exit 字段严格分离。"""
        if not candidate_id:
            return 0
        if event_ts_s is None:
            event_ts_s = time.time()
        if self._buffer_write("link_execution", {
            key: value for key, value in locals().items() if key != "self"
        }):
            return 0
        sets: dict[str, object] = {}
        status_upper = (execution_status or "").upper()
        event_ts = float(event_ts_s)
        phase = str(execution_phase or "").strip().lower()
        if phase not in {"entry", "exit"}:
            phase = "exit" if (
                status_upper == "CLOSED"
                or exit_reason or exit_price is not None
                or realized_pnl is not None or realized_return_ratio is not None
            ) else "entry"

        common = {
            # 兼容状态保留“入场状态/最终 CLOSED”；保护单 ACK 等退出中间态
            # 只写 exit_execution_status，不再污染旧 entry 读侧。
            "execution_status": (
                execution_status
                if execution_status and (phase == "entry" or status_upper == "CLOSED")
                else None
            ),
            "exit_reason": exit_reason or None,
            "realized_pnl": realized_pnl,
            "realized_pnl_usdt": realized_pnl,
            "exit_price": exit_price,
            "realized_return_ratio": realized_return_ratio,
            "portfolio_risk_action": portfolio_risk_action or None,
            "portfolio_risk_json": (
                json.dumps(portfolio_risk, ensure_ascii=False, default=str)
                if portfolio_risk is not None else None
            ),
            "closed_ts_s": event_ts if status_upper == "CLOSED" else None,
        }
        for key, val in common.items():
            if val is not None:
                sets[key] = val

        if phase == "entry":
            entry_values = {
                "entry_order_intent_id": order_intent_id or None,
                "entry_execution_status": execution_status or None,
                "entry_fill_price": fill_price,
                "entry_fee_usdt": fee_usdt,
                "entry_slippage_bps": slippage_bps,
                "entry_execution_method": execution_method or None,
                "entry_position_origin": position_origin or None,
                "entry_last_submitted_ts_s": (
                    event_ts if status_upper == "SUBMITTING" else None
                ),
                "entry_fill_observed_ts_s": (
                    event_ts if status_upper == "FILLED" else None
                ),
                "entry_exchange_fill_ts_s": exchange_fill_ts_s,
                "entry_position_opened_ts_s": (
                    event_ts if status_upper in ("OPEN", "OPENED") else None
                ),
                # 兼容列只镜像 entry，exit 永不再覆盖。
                "order_intent_id": order_intent_id or None,
                "fill_price": fill_price,
                "fee_usdt": fee_usdt,
                "slippage_bps": slippage_bps,
                "execution_method": execution_method or None,
                "position_origin": position_origin or None,
                "filled_ts_s": event_ts if status_upper == "FILLED" else None,
                "position_opened_ts_s": (
                    event_ts if status_upper in ("OPEN", "OPENED") else None
                ),
            }
            for key, val in entry_values.items():
                if val is not None:
                    sets[key] = val
        else:
            exit_values = {
                "exit_order_intent_id": order_intent_id or None,
                "exit_execution_status": execution_status or None,
                "exit_fill_price": fill_price,
                "exit_fee_usdt": fee_usdt,
                "exit_slippage_bps": slippage_bps,
                "exit_execution_method": execution_method or None,
                "exit_order_submitted_ts_s": (
                    event_ts if status_upper == "SUBMITTING" else None
                ),
                "exit_fill_observed_ts_s": (
                    event_ts if status_upper == "FILLED" else None
                ),
                "exit_exchange_fill_ts_s": exchange_fill_ts_s,
            }
            for key, val in exit_values.items():
                if val is not None:
                    sets[key] = val
        if not sets:
            return 0
        try:
            with self._lock:
                cols = ",".join(f"{k}=?" for k in sets)
                cur = self._conn.execute(
                    f"UPDATE candidates SET {cols} WHERE candidate_id=?",
                    list(sets.values()) + [candidate_id],
                )
                if phase == "entry" and status_upper == "SUBMITTING":
                    self._conn.execute(
                        "UPDATE candidates SET "
                        "entry_first_submitted_ts_s="
                        "COALESCE(entry_first_submitted_ts_s,?),"
                        "order_submitted_ts_s="
                        "COALESCE(order_submitted_ts_s,?) "
                        "WHERE candidate_id=?",
                        (event_ts, event_ts, candidate_id),
                    )
                self._conn.commit()
                return int(cur.rowcount)
        except Exception as exc:
            log.debug(f"研究执行结果关联失败: {exc}")
            self._raise_in_writer(exc)
            return 0

    def link_execution_timing(
        self, *, candidate_id: str, stage: str,
        event_ts_s: Optional[float] = None, context: Optional[dict] = None,
    ) -> int:
        """追加一段入场时间线；纯研究旁路，失败不影响执行。"""
        if not candidate_id or not stage:
            return 0
        payload = {
            "candidate_id": candidate_id,
            "stage": stage,
            "event_ts_s": event_ts_s,
            "context": dict(context or {}),
        }
        if self._buffer_write("link_execution_timing", payload):
            return 0
        ts_s = float(event_ts_s if event_ts_s is not None else time.time())
        try:
            with self._lock:
                row = self._conn.execute(
                    "SELECT execution_timing_json,signal_emitted_ts_s "
                    "FROM candidates WHERE candidate_id=? ORDER BY id DESC LIMIT 1",
                    (candidate_id,),
                ).fetchone()
                if row is None:
                    return 0
                try:
                    timing = json.loads(row[0] or "{}")
                except (TypeError, json.JSONDecodeError):
                    timing = {}
                if not isinstance(timing, dict):
                    timing = {}
                timing["contract"] = "entry_execution_timing_v2"
                timestamps = timing.setdefault("timestamps_s", {})
                timestamps[str(stage)] = ts_s
                if row[1] is not None:
                    # 历史列 signal_emitted_ts_s 实际写的是行情 trade_ts，明确命名为
                    # source_event，避免把行情陈旧度误判成进程内处理耗时。
                    timestamps.setdefault("signal_source_event", float(row[1]))
                created_local_ts = (context or {}).get("signal_created_local_ts_s")
                if created_local_ts is not None:
                    try:
                        timestamps.setdefault(
                            "signal_created_local", float(created_local_ts),
                        )
                    except (TypeError, ValueError):
                        pass
                details = timing.setdefault("context", {})
                if context:
                    details[str(stage)] = dict(context)
                ordered = (
                    "signal_source_event", "signal_created_local",
                    "signal_enqueued", "signal_queue_dequeued",
                    "executor_risk_passed", "liquidity_check_started",
                    "liquidity_check_completed", "entry_preflight_started",
                    "entry_preflight_completed", "maker_started",
                    "maker_intent_created", "maker_order_submitted", "maker_completed",
                    "ioc_started", "ioc_intent_created", "ioc_order_submitted",
                    "ioc_completed", "exchange_fill_event", "fill_observed",
                    "position_opened",
                )
                durations: dict[str, float] = {}
                previous_name = None
                previous_ts = None
                for name in ordered:
                    value = timestamps.get(name)
                    if value is None:
                        continue
                    value = float(value)
                    if previous_ts is not None:
                        durations[f"{previous_name}_to_{name}"] = round(
                            max(0.0, value - previous_ts) * 1000.0, 3
                        )
                    previous_name, previous_ts = name, value
                timing["durations_ms"] = durations
                encoded = json.dumps(
                    timing, ensure_ascii=False, separators=(",", ":"), default=str,
                )
                cur = self._conn.execute(
                    "UPDATE candidates SET execution_timing_json=? "
                    "WHERE candidate_id=?",
                    (encoded, candidate_id),
                )
                self._conn.commit()
                return int(cur.rowcount)
        except Exception as exc:
            log.debug("研究执行耗时关联失败: %s", exc)
            self._raise_in_writer(exc)
            return 0

    def advance_position_shadow_exit(
        self, *, candidate_id: str, entry_price: float, mark_price: float,
        opened_at_s: float, event_ts_s: Optional[float] = None,
    ) -> int:
        """真钱持仓仍在时继续推进 P1 影子档；不回读、不影响真实出场。"""
        if not candidate_id or entry_price <= 0 or mark_price <= 0 or opened_at_s <= 0:
            return 0
        payload = {
            "candidate_id": candidate_id,
            "entry_price": entry_price,
            "mark_price": mark_price,
            "opened_at_s": opened_at_s,
            "event_ts_s": event_ts_s,
        }
        if self._buffer_write("advance_position_shadow_exit", payload):
            return 0
        now = float(event_ts_s if event_ts_s is not None else time.time())
        ret = float(mark_price) / float(entry_price) - 1.0
        age = max(0.0, now - float(opened_at_s))
        try:
            with self._lock:
                self._conn.row_factory = sqlite3.Row
                row = self._conn.execute(
                    "SELECT * FROM candidates WHERE candidate_id=? "
                    "ORDER BY id DESC LIMIT 1",
                    (candidate_id,),
                ).fetchone()
                self._conn.row_factory = None
                if row is None:
                    return 0
                sets: dict[str, object] = {}
                self._simulate_shadow_exit(row, ret, age, now, sets)
                allowed = {
                    key: value for key, value in sets.items()
                    if key in {
                        "shadow_exit_return", "shadow_exit_reason",
                        "shadow_exit_ts_s", "shadow_peak_return",
                        "shadow_exit_variants_json",
                    }
                }
                if not allowed:
                    return 0
                cols = ",".join(f"{key}=?" for key in allowed)
                cur = self._conn.execute(
                    f"UPDATE candidates SET {cols} WHERE candidate_id=?",
                    list(allowed.values()) + [candidate_id],
                )
                self._conn.commit()
                return int(cur.rowcount)
        except Exception as exc:
            log.debug("持仓影子出场推进失败: %s", exc)
            self._raise_in_writer(exc)
            return 0

    def candidate_lifecycle(self, candidate_id: str) -> dict:
        """返回一个候选从 Radar 到退出的有序链路，供审计/API 使用。"""
        if not candidate_id:
            return {"candidate_id": "", "candidates": [], "events": []}
        try:
            with self._lock:
                self._conn.row_factory = sqlite3.Row
                candidates = self._conn.execute(
                    "SELECT * FROM candidates WHERE candidate_id=? ORDER BY created_ts_s,id",
                    (candidate_id,),
                ).fetchall()
                events = self._conn.execute(
                    "SELECT * FROM funnel_events WHERE candidate_id=? ORDER BY created_ts,id",
                    (candidate_id,),
                ).fetchall()
                self._conn.row_factory = None
            return {
                "candidate_id": candidate_id,
                "candidates": [dict(row) for row in candidates],
                "events": [dict(row) for row in events],
            }
        except Exception as exc:
            log.debug(f"研究链路读取失败: {exc}")
            return {"candidate_id": candidate_id, "candidates": [], "events": [], "error": str(exc)}

    def discovery_lifecycle(self, discovery_id: str) -> dict:
        """按 discovery_id 返回其下全部 candidate episode 与漏斗事件。"""
        if not discovery_id:
            return {"discovery_id": "", "candidates": [], "events": []}
        try:
            with self._lock:
                self._conn.row_factory = sqlite3.Row
                candidates = self._conn.execute(
                    "SELECT * FROM candidates WHERE discovery_id=? ORDER BY created_ts_s,id",
                    (discovery_id,),
                ).fetchall()
                events = self._conn.execute(
                    "SELECT * FROM funnel_events WHERE discovery_id=? ORDER BY created_ts,id",
                    (discovery_id,),
                ).fetchall()
                self._conn.row_factory = None
            return {
                "discovery_id": discovery_id,
                "candidates": [dict(row) for row in candidates],
                "events": [dict(row) for row in events],
            }
        except Exception as exc:
            return {"discovery_id": discovery_id, "candidates": [], "events": [], "error": str(exc)}

    # ── 打标（由 research_stamp_loop 调用，物理隔离于决策路径）──────────────
    def _open_rows(self) -> list[sqlite3.Row]:
        with self._lock:
            self._conn.row_factory = sqlite3.Row
            cur = self._conn.execute(
                "SELECT * FROM candidates WHERE done=0 ORDER BY created_ts_s ASC LIMIT 5000"
            )
            rows = cur.fetchall()
            self._conn.row_factory = None
        return rows

    @staticmethod
    def _row_get(row: sqlite3.Row, key: str, default=None):
        try:
            v = row[key]
        except (IndexError, KeyError):
            return default
        return default if v is None else v

    def _simulate_trail_px_atr_variant(
        self,
        variants: dict,
        *,
        ret: float,
        age: float,
        now: float,
        cost: float,
        trailing_atr_pct: Optional[float],
        live_hard_stop: float,
    ) -> None:
        """旁路对照：硬止 + 微峰窗内 TP + 现价×(1−ATR) 只上移；过窗不 timeout。"""
        peak_need, dd_need, _, _ = _r45_exit_micro_params()
        window_s = _micro_peak_window_s()
        atr = _trail_px_atr_pct(trailing_atr_pct)
        act = _trail_px_atr_activation()
        variant = variants.get(_R45_EXIT_PX_ATR)
        if not isinstance(variant, dict):
            variant = {
                "kind": _R45_EXIT_PX_ATR,
                "activation": act,
                "drawdown": dd_need,
                "atr_pct": atr,
                "window_s": window_s,
                "hard_stop": live_hard_stop,
                "micro_activation": peak_need,
                "micro_drawdown": dd_need,
                "peak_return": 0.0,
                "trail_active": False,
                "trail_stop_return": None,
                "exit_return": None,
                "exit_reason": None,
                "exit_ts_s": None,
            }
            variants[_R45_EXIT_PX_ATR] = variant
        if variant.get("exit_reason") is not None:
            return
        variant["activation"] = act
        variant["drawdown"] = dd_need
        variant["atr_pct"] = atr
        variant["window_s"] = window_s
        variant["hard_stop"] = live_hard_stop
        variant["micro_activation"] = peak_need
        variant["micro_drawdown"] = dd_need

        peak = max(float(variant.get("peak_return") or 0.0), float(ret))
        variant["peak_return"] = peak
        hs = float(variant.get("hard_stop") or live_hard_stop)
        handoff = _micro_peak_handoff_pct()
        reason: Optional[str] = None
        if ret <= -hs:
            reason = "stop"
        elif (
            _in_micro_peak_window(age, float(variant.get("window_s") or window_s))
            and (handoff <= 0 or peak < handoff)
            and peak >= float(variant.get("micro_activation") or peak_need)
            and peak - ret >= float(variant.get("micro_drawdown") or dd_need)
        ):
            reason = "tp"
        else:
            active, stop_ret, hit = ratchet_px_atr_trail(
                current_return=ret,
                atr_pct=float(variant.get("atr_pct") or atr),
                activation_pct=float(variant.get("activation") or act),
                active=bool(variant.get("trail_active")),
                stop_return=variant.get("trail_stop_return"),
            )
            variant["trail_active"] = active
            variant["trail_stop_return"] = stop_ret if active else None
            if hit:
                reason = "trailing_stop"
        if reason is not None:
            variant["exit_return"] = ret - cost
            variant["exit_reason"] = reason
            variant["exit_ts_s"] = now

    @staticmethod
    def _base_protection_variant(
        variants: dict, name: str, *, activation: float, drawdown: float,
        hard_stop: float, cost: float,
    ) -> dict:
        variant = variants.get(name)
        if not isinstance(variant, dict):
            variant = {
                "kind": name,
                "activation": activation,
                "drawdown": drawdown,
                "hard_stop": hard_stop,
                "roundtrip_cost": cost,
                "peak_return": 0.0,
                "armed": False,
                "armed_ts_s": None,
                "stop_return": -hard_stop,
                "exit_return": None,
                "exit_reason": None,
                "exit_ts_s": None,
            }
            variants[name] = variant
        return variant

    def _simulate_sticky_variants(
        self, variants: dict, *, ret: float, now: float, cost: float,
        activation: float, drawdown: float, hard_stop: float,
    ) -> None:
        """2% 武装一旦发生不因 30m 窗结束而丢失；full 档另加净保本地板。"""
        for name, fee_floor in (
            (_R45_EXIT_STICKY, False),
            (_R45_EXIT_STICKY_FLOOR, True),
        ):
            variant = self._base_protection_variant(
                variants, name, activation=activation, drawdown=drawdown,
                hard_stop=hard_stop, cost=cost,
            )
            if variant.get("exit_reason") is not None:
                continue
            peak = max(float(variant.get("peak_return") or 0.0), float(ret))
            variant["peak_return"] = peak
            if not variant.get("armed") and peak >= activation:
                variant["armed"] = True
                variant["armed_ts_s"] = now
            stop = -hard_stop
            if variant.get("armed"):
                stop = peak - drawdown
                if fee_floor:
                    # gross return 至少覆盖双边成本，扣费后才是真正保本。
                    stop = max(stop, cost)
            variant["stop_return"] = stop
            reason = None
            if not variant.get("armed") and ret <= -hard_stop:
                reason = "hard_stop"
            elif variant.get("armed") and ret <= stop:
                reason = "sticky_trailing_floor" if fee_floor else "sticky_trailing"
            if reason:
                variant["exit_return"] = ret - cost
                variant["exit_reason"] = reason
                variant["exit_ts_s"] = now

    def _simulate_partial_variant(
        self, variants: dict, *, ret: float, now: float, cost: float,
        activation: float, drawdown: float, hard_stop: float,
        trailing_atr_pct: Optional[float],
    ) -> None:
        """微峰触发先兑现 50%，余仓用 ATR 只上移并带净保本地板。"""
        name = _R45_EXIT_PARTIAL
        variant = self._base_protection_variant(
            variants, name, activation=activation, drawdown=drawdown,
            hard_stop=hard_stop, cost=cost,
        )
        variant.setdefault("partial_fraction", 0.5)
        variant.setdefault("partial_done", False)
        variant.setdefault("partial_return", None)
        variant.setdefault("partial_net_return", None)
        variant.setdefault("remainder_stop_return", None)
        variant.setdefault("atr_pct", _trail_px_atr_pct(trailing_atr_pct))
        if variant.get("exit_reason") is not None:
            return
        peak = max(float(variant.get("peak_return") or 0.0), float(ret))
        variant["peak_return"] = peak
        if not variant.get("armed") and peak >= activation:
            variant["armed"] = True
            variant["armed_ts_s"] = now
        if not variant.get("partial_done"):
            if not variant.get("armed") and ret <= -hard_stop:
                variant["exit_return"] = ret - cost
                variant["exit_reason"] = "hard_stop"
                variant["exit_ts_s"] = now
                return
            if variant.get("armed") and peak - ret >= drawdown:
                variant["partial_done"] = True
                variant["partial_return"] = ret
                variant["partial_net_return"] = ret - cost
                variant["partial_ts_s"] = now
                proposed = (1.0 + ret) * (
                    1.0 - float(variant.get("atr_pct") or 0.0)
                ) - 1.0
                variant["remainder_stop_return"] = max(cost, proposed)
            return

        atr = float(variant.get("atr_pct") or _trail_px_atr_pct(trailing_atr_pct))
        proposed = (1.0 + ret) * (1.0 - atr) - 1.0
        old_stop = float(variant.get("remainder_stop_return") or cost)
        stop = max(cost, old_stop, proposed)
        variant["remainder_stop_return"] = stop
        if ret <= stop:
            fraction = float(variant.get("partial_fraction") or 0.5)
            first = float(variant.get("partial_net_return") or 0.0)
            second = ret - cost
            variant["exit_return"] = fraction * first + (1.0 - fraction) * second
            variant["remainder_return"] = ret
            variant["remainder_net_return"] = second
            variant["exit_reason"] = "remainder_trailing_floor"
            variant["exit_ts_s"] = now

    def _simulate_graded_variant(
        self, variants: dict, *, ret: float, now: float, cost: float,
        activation: float, drawdown: float, hard_stop: float,
    ) -> None:
        """0.5%～1.99% 分级保护实验；档位写进 JSON，绝不作为实盘参数。"""
        name = _R45_EXIT_GRADED
        variant = self._base_protection_variant(
            variants, name, activation=activation, drawdown=drawdown,
            hard_stop=hard_stop, cost=cost,
        )
        bands = [
            {"peak": 0.005, "floor": -0.020},
            {"peak": 0.010, "floor": -0.010},
            {"peak": 0.015, "floor": cost},
        ]
        variant["bands"] = bands
        if variant.get("exit_reason") is not None:
            return
        peak = max(float(variant.get("peak_return") or 0.0), float(ret))
        variant["peak_return"] = peak
        stop = -hard_stop
        reached = None
        for band in bands:
            if peak >= float(band["peak"]):
                stop = max(stop, float(band["floor"]))
                reached = float(band["peak"])
        if peak >= activation:
            variant["armed"] = True
            variant["armed_ts_s"] = variant.get("armed_ts_s") or now
            stop = max(stop, cost, peak - drawdown)
            reached = activation
        variant["reached_peak_band"] = reached
        variant["stop_return"] = stop
        if ret <= stop:
            variant["exit_return"] = ret - cost
            variant["exit_reason"] = (
                "graded_floor" if reached is not None else "hard_stop"
            )
            variant["exit_ts_s"] = now

    def _simulate_shadow_exit(
        self, row: sqlite3.Row, ret: float, age: float, now: float, sets: dict
    ) -> None:
        """按策略并行模拟影子出场（R45/雷达 live + 旁路 trail_px_atr）。"""
        strategy_id = self._row_get(row, "strategy_id")
        if strategy_id in _R45_RADAR_STRATEGY_IDS:
            self._simulate_r45_radar_exit(row, ret, age, now, sets)

    def _simulate_r45_radar_exit(
        self, row: sqlite3.Row, ret: float, age: float, now: float, sets: dict
    ) -> None:
        """R45/雷达：primary=live 走 r45_exit 函数试算；旁路 trail_px_atr 现价×(1−ATR) 只上移。"""
        _, _, _, cost = _r45_exit_micro_params()
        metrics = _parse_metrics_json(self._row_get(row, "metrics_json"))
        atr_raw = metrics.get("trailing_atr_pct")
        trailing_atr_pct = (
            float(atr_raw) if atr_raw is not None and float(atr_raw) > 0 else None
        )
        configured = _r45_exit_variant_specs(trailing_atr_pct)
        primary_name = _R45_EXIT_PRIMARY
        configured_names = {name for name, *_ in configured} | {
            _R45_EXIT_PX_ATR, _R45_EXIT_STICKY, _R45_EXIT_STICKY_FLOOR,
            _R45_EXIT_PARTIAL, _R45_EXIT_GRADED,
        }
        fn_cfg = _r45_fn_sim_cfg()
        trail_atr = _trail_px_atr_pct(trailing_atr_pct)

        raw_state = self._row_get(row, "shadow_exit_variants_json", "")
        try:
            state = json.loads(raw_state) if raw_state else {}
        except (TypeError, json.JSONDecodeError):
            state = {}
        if not isinstance(state, dict) or not isinstance(state.get("variants"), dict):
            state = {
                "version": _SHADOW_EXIT_JSON_VERSION,
                "primary": primary_name,
                "tracking_started_age_s": round(max(0.0, age), 3),
                "path_complete": age <= 2 * _STAMP_INTERVAL,
                "variants": {},
            }

        variants = state["variants"]
        # 旧多档行：把最接近实盘的一档提升为 live，避免中途丢状态。
        if primary_name not in variants:
            for legacy in _R45_EXIT_LEGACY_PRIMARY:
                legacy_v = variants.get(legacy)
                if isinstance(legacy_v, dict):
                    variants[primary_name] = dict(legacy_v)
                    break

        state["primary"] = primary_name
        live_existing = variants.get(primary_name)
        live_already_closed = (
            isinstance(live_existing, dict)
            and live_existing.get("exit_reason") is not None
        )
        try:
            old_ver = int(state.get("version") or 0)
        except (TypeError, ValueError):
            old_ver = 0
        # 已用旧口径收口的样本不改写、不升 version，避免和新函数试算混计。
        if live_already_closed and 0 < old_ver < _SHADOW_EXIT_JSON_VERSION:
            state["version"] = old_ver
        else:
            state["version"] = max(_SHADOW_EXIT_JSON_VERSION, old_ver)
        legacy_reason = self._row_get(row, "shadow_exit_reason")
        for name, activation, drawdown, window_s, hard_stop in configured:
            if name not in variants:
                variant = {
                    "kind": "r45_fn",
                    "activation": activation,
                    "drawdown": drawdown,
                    "window_s": window_s,
                    "hard_stop": hard_stop,
                    "peak_return": 0.0,
                    "exit_return": None,
                    "exit_reason": None,
                    "exit_ts_s": None,
                    "trailing_active": False,
                    "trailing_stop_price": None,
                }
                if name == primary_name and legacy_reason is not None:
                    variant.update({
                        "peak_return": float(self._row_get(
                            row, "shadow_peak_return", 0.0
                        )),
                        "exit_return": self._row_get(row, "shadow_exit_return"),
                        "exit_reason": legacy_reason,
                        "exit_ts_s": self._row_get(row, "shadow_exit_ts_s"),
                    })
                variants[name] = variant
            else:
                # 热参变更时同步口径字段（已出场的行不改结果）。
                variant = variants[name]
                if variant.get("exit_reason") is None:
                    variant["activation"] = activation
                    variant["drawdown"] = drawdown
                    variant["window_s"] = window_s
                    variant["hard_stop"] = hard_stop
                    variant["kind"] = "r45_fn"

        primary_exited_now = False
        live = variants.get(primary_name)
        if isinstance(live, dict):
            live_hs = float(live.get("hard_stop") or 0.0)
            if live_hs <= 0:
                live_hs = float(_r45_exit_micro_params()[2])
            if _step_r45_fn_live(
                live,
                ret=ret, age=age, now=now, cost=cost,
                hard_stop=live_hs,
                atr_pct=trail_atr, cfg=fn_cfg,
            ) and self._row_get(row, "shadow_exit_reason") is None:
                primary_exited_now = True

        self._simulate_trail_px_atr_variant(
            variants,
            ret=ret,
            age=age,
            now=now,
            cost=cost,
            trailing_atr_pct=trailing_atr_pct,
            live_hard_stop=float(
                (variants.get(primary_name) or {}).get("hard_stop")
                or _r45_exit_micro_params()[2]
            ),
        )
        activation, drawdown, fixed_hard_stop, _ = _r45_exit_micro_params()
        effective_hard_stop = float(
            (variants.get(primary_name) or {}).get("hard_stop") or fixed_hard_stop
        )
        self._simulate_sticky_variants(
            variants, ret=ret, now=now, cost=cost,
            activation=activation, drawdown=drawdown,
            hard_stop=effective_hard_stop,
        )
        self._simulate_partial_variant(
            variants, ret=ret, now=now, cost=cost,
            activation=activation, drawdown=drawdown,
            hard_stop=effective_hard_stop,
            trailing_atr_pct=trailing_atr_pct,
        )
        self._simulate_graded_variant(
            variants, ret=ret, now=now, cost=cost,
            activation=activation, drawdown=drawdown,
            hard_stop=effective_hard_stop,
        )

        # 旧多档不再继续推进，避免研究页又冒出对照芯片。
        for name in list(variants.keys()):
            if name not in configured_names and name != primary_name:
                # 保留历史 JSON 供追溯，但不作为 primary。
                pass

        primary = variants.get(primary_name)
        if primary and self._row_get(row, "shadow_exit_reason") is None:
            sets["shadow_peak_return"] = float(primary["peak_return"])
            if primary_exited_now:
                sets["shadow_exit_return"] = primary["exit_return"]
                sets["shadow_exit_reason"] = primary["exit_reason"]
                sets["shadow_exit_ts_s"] = primary["exit_ts_s"]
        sets["shadow_exit_variants_json"] = json.dumps(
            state, ensure_ascii=False, separators=(",", ":")
        )

    def _apply_stamp(self, row: sqlite3.Row, price: float, px_source: str) -> None:
        now = time.time()
        rid = row["id"]
        created = row["created_ts_s"] if row["created_ts_s"] is not None else row["created_ts"]
        sig_px = row["signal_price"] if row["signal_price"] is not None else row["signal_px"]
        direction = row["direction"] or "long"
        age = now - created
        if sig_px <= 0 or price <= 0:
            return
        raw_ret = (price - sig_px) / sig_px
        # 归一成"顺着交易方向"的收益（r45 做多为正；空头则取反）
        ret = raw_ret if direction != "short" else -raw_ret

        sets: dict[str, object] = {
            "last_px": price, "last_stamp_ts": now, "px_source": px_source,
            "last_price": price, "last_stamp_ts_s": now, "price_source": px_source,
        }
        try:
            label_quality = json.loads(row["label_quality_json"] or "{}")
        except (KeyError, TypeError, json.JSONDecodeError):
            label_quality = {}

        # MFE/MAE 严格限定在 1h 路径内。迟到恢复价可以用于标记质量，
        # 但不能冒充历史路径极值或先到方向。
        path_in_window = 0.0 <= age <= _MAX_HORIZON
        if path_in_window:
            # mfe/mae 起点固定是 0.0（signal_px 处 age=0, ret=0）。
            mfe = row["mfe"] if row["mfe"] is not None else 0.0
            mae = row["mae"] if row["mae"] is not None else 0.0
            if ret > mfe:
                sets["mfe"] = ret
                sets["t_mfe"] = age
                sets["max_favorable_excursion_ratio"] = ret
                sets["time_to_mfe_s"] = age
            if ret < mae:
                sets["mae"] = ret
                sets["t_mae"] = age
                sets["max_adverse_excursion_ratio"] = ret
                sets["time_to_mae_s"] = age
            if not row["first_extreme"]:
                # 首个显著移动方向（阈值 0.3%）。
                if ret >= 0.003:
                    sets["first_extreme"] = "up"
                elif ret <= -0.003:
                    sets["first_extreme"] = "down"
            if (row["time_to_favorable_threshold_s"] is None
                    and ret >= _PATH_THRESHOLD_RATIO):
                sets["time_to_favorable_threshold_s"] = age
                if not row["first_threshold_cross"]:
                    sets["first_threshold_cross"] = "favorable"
            if (row["time_to_adverse_threshold_s"] is None
                    and ret <= -_PATH_THRESHOLD_RATIO):
                sets["time_to_adverse_threshold_s"] = age
                if not row["first_threshold_cross"]:
                    sets["first_threshold_cross"] = "adverse"

        # 到期的时间尺度盖收益（首个越过 horizon 的采样点）
        for secs, legacy_col, canonical_col in _HORIZONS:
            if age >= secs and row[canonical_col] is None:
                lateness_s = max(0.0, age - secs)
                if lateness_s <= _horizon_lateness_tol(secs):
                    sets[legacy_col] = ret
                    sets[canonical_col] = ret
                    label_quality[canonical_col] = {
                        "status": "ok", "lateness_s": round(lateness_s, 3),
                    }
                elif canonical_col not in label_quality:
                    # 进程中断/行情缺失后不能拿恢复时价格冒充历史时点价格。
                    label_quality[canonical_col] = {
                        "status": "missed_late", "lateness_s": round(lateness_s, 3),
                    }

        sets["label_quality_json"] = json.dumps(
            label_quality, ensure_ascii=False, separators=(",", ":")
        )

        # 影子出场模拟：函数试算走 r45_exit（硬止+微峰+斜率追踪），旁路对照仍写 JSON。
        self._simulate_shadow_exit(row, ret, age, now, sets)

        done = 1 if age >= _MAX_HORIZON else 0
        if done:
            sets["done"] = 1

        cols = ", ".join(f"{k}=?" for k in sets)
        vals = list(sets.values()) + [rid]
        try:
            with self._lock:
                self._conn.execute(f"UPDATE candidates SET {cols} WHERE id=?", vals)
        except Exception as e:
            log.debug(f"研究打标更新失败 id={rid}: {e}")

    def stamp_once(self, price_lookup) -> int:
        """扫描所有未完成行，用 price_lookup(symbol)->(price, source) 盖前向收益。返回处理行数。"""
        self._refresh_emergency_disk_guard()
        if self._emergency_write_pause_reason:
            return 0
        rows = self._open_rows()
        n = 0
        for row in rows:
            try:
                price, source = price_lookup(row["symbol"])
            except Exception:
                price, source = 0.0, ""
            if price and price > 0:
                self._apply_stamp(row, price, source)
                n += 1
            else:
                # 拿不到价（币已出监控列表、流断）：到期仍未补上则标记结束，避免永远滞留
                created = row["created_ts_s"] if row["created_ts_s"] is not None else row["created_ts"]
                age = time.time() - created
                if age >= _MAX_HORIZON and not row["done"]:
                    try:
                        try:
                            label_quality = json.loads(row["label_quality_json"] or "{}")
                        except (TypeError, json.JSONDecodeError):
                            label_quality = {}
                        for secs, _legacy_col, canonical_col in _HORIZONS:
                            if row[canonical_col] is None and canonical_col not in label_quality:
                                label_quality[canonical_col] = {
                                    "status": "missing_price",
                                    "lateness_s": round(max(0.0, age - secs), 3),
                                }
                        with self._lock:
                            self._conn.execute(
                                "UPDATE candidates SET done=1,label_quality_json=? WHERE id=?",
                                (json.dumps(label_quality, ensure_ascii=False, separators=(",", ":")),
                                 row["id"]),
                            )
                    except Exception:
                        pass
        with self._lock:
            self._conn.commit()
        return n

    def close(self) -> None:
        if self._writer_thread is not None:
            deadline = time.monotonic() + 5.0
            while self._write_queue.unfinished_tasks and time.monotonic() < deadline:
                time.sleep(0.01)
            self._writer_stop.set()
            try:
                self._write_queue.put_nowait(None)
            except queue.Full:
                pass
            self._writer_thread.join(timeout=5.0)
            if self._writer_thread.is_alive():
                log.warning("研究写线程未在退出窗口内停止；交由进程退出回收")
                return
        try:
            self._conn.close()
        except Exception:
            pass


ShadowStore = ResearchStore


async def research_stamp_loop(state, cfg) -> None:
    """物理隔离的打标协程：每 _STAMP_INTERVAL 秒用进程内当前价盖前向收益。

    价来源优先级：engine_states[sym].current_price（逐笔成交，精确）→ radar_prices（miniTicker）。
    两者都拿不到则该轮跳过，到最长 horizon 仍无价时结束该行（标注来源缺失）。
    """
    store: Optional[ResearchStore] = getattr(state, "research_store", None)
    if store is None:
        log.info("研究打标协程未启动：state.research_store 未初始化")
        return
    log.info("研究打标协程启动")

    def _price_lookup(symbol: str):
        es = state.engine_states.get(symbol)
        if es is not None and getattr(es, "current_price", 0.0):
            return float(es.current_price), "tape"
        radar_px = getattr(state, "radar_prices", {}).get(symbol, 0.0)
        if radar_px:
            return float(radar_px), "mini_ticker"
        return 0.0, ""

    while True:
        try:
            if not cfg.research_telemetry_enabled:
                await asyncio.sleep(_STAMP_INTERVAL)
                continue
            # sqlite 同步调用放线程池，避免阻塞事件循环
            await asyncio.to_thread(store.stamp_once, _price_lookup)
            await asyncio.sleep(_STAMP_INTERVAL)
        except asyncio.CancelledError:
            break
        except Exception as e:
            log.warning(f"研究打标协程异常: {e}")
            await asyncio.sleep(_STAMP_INTERVAL)


shadow_stamp_loop = research_stamp_loop
