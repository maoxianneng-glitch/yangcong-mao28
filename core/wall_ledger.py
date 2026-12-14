"""急跌池 ∪ 活跃候选/持仓 ∪ 预热预算 的挂单墙事件账本（研究旁路）。

公开 L2 只有价档合计、没有订单号。这里只记事件和有界内存，并按事件保存有界原始窗，
不参与 Engine / live_abs / OMS。假墙认定是价档代理，不是监管级账户认定。
"""
from __future__ import annotations

import asyncio
import statistics
import struct
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

from core.http_transport import abandon_cancelled_tasks, wait_or_abandon
from services.logger import get_logger

log = get_logger("wall-ledger-research")

# v5: 优先币全频、普通预热 1Hz；原始帧只留有界内存，磁盘写终态事件/事件窗。
FEATURE_VERSION = "wall_ledger_v5"
WALL_UNSUBSCRIBE_TIMEOUT_S = 5.0
WARMUP_TOP_DEFAULT = 12
DEPTH_LIMIT = 20
NEAR_RATIO = 0.03
FAR_EXPIRE_RATIO = 0.05
LIVE_TTL_S = 20 * 60
EVENT_RETENTION_S = 24 * 3600
THICK_MULT = 3.0
MIN_WALL_NOTIONAL = 500.0
FLICKER_MIN = 2
FLICKER_EMIT_EVERY = 10
QTY_DROP_FRAC = 0.25
PULLED_TAPE_MAX_FRAC = 0.30
EATEN_TAPE_MIN_FRAC = 0.70
OPPOSITE_WINDOW_S = 5.0
OPPOSITE_RATIO = 0.55
OPPOSITE_MIN_NOTIONAL = 200.0
OPPOSITE_MIN_FRAC_OF_PEAK = 0.05
OPPOSITE_PRICE_BAND = 0.005
OPPOSITE_TICKS = 6
BAIT_CLUSTER_TS_S = 1.0
BAIT_MOVE_FRAC = 0.003
APPROACH_CLOSE_FRAC = 0.25
APPROACH_MIN_TICKS = 3
LAYERING_N = 3
LAYERING_MS = 500
ICEBERG_REPLENISH_FRAC = 0.50
TAPE_MAXLEN = 2500
MID_RING_MAXLEN = 240
EVENT_PENDING_MAX = 5000
FLUSH_INTERVAL_S = 30.0
FLUSH_PENDING_MIN = 500
BACKGROUND_PROCESS_INTERVAL_S = 1.0
EPISODE_REOPEN_GAP_S = OPPOSITE_WINDOW_S
RECENT_EVENT_MAXLEN = 2000
PAPER_SUMMARY_LOOKBACK_S = 120.0
PAPER_SUMMARY_BAND_RATIO = 0.003
PAPER_SUMMARY_MAX_BOOK_AGE_S = 3.0
ATOMIC_BOOK_MAX_AGE_S = 2.5
RAW_RING_SECONDS = 150.0
RAW_RING_MAX_FRAMES = 3300
RAW_GAP_MAX_MS = 2000
RAW_ISOLATED_GAP_MAX_MS = 8000
RAW_COVERAGE_RATIO_MIN = 0.95
RAW_FRAME_RATE_MIN_HZ = 0.8
BAR_PENDING_MAX = 20_000
RAW_BLOCK_PENDING_MAX = 128
RAW_CAPTURE_MAX = 64
RAW_CAPTURE_REQUEST_MAX = 256
EVENT_BLOCK_RETENTION_S = 30 * 24 * 3600
BAR_RETENTION_S = 2 * 24 * 3600
RAW_WINDOW_RETENTION_S = 1 * 24 * 3600
TERMINAL_EVENT_KINDS = frozenset({
    "pulled", "eaten", "mixed", "iceberg", "layering",
    "bait_confirmed", "bait_failed",
})
_RAW_BOOK_KEYS = frozenset({"bids", "asks", "book", "depth", "raw"})


def select_wall_symbols(
    crash_list,
    warmup_list,
    *,
    warmup_top: int = WARMUP_TOP_DEFAULT,
) -> list[str]:
    """急跌全员 ∪ 预热前 N；急跌为空时仍盯预热前排。"""
    top_n = max(1, int(warmup_top or WARMUP_TOP_DEFAULT))
    crash = [str(s) for s in (crash_list or []) if s]
    warmup = [str(s) for s in (warmup_list or []) if s][:top_n]
    return list(dict.fromkeys(crash + warmup))


def infer_tick(prices: list[float]) -> float:
    diffs = [
        abs(a - b)
        for a, b in zip(prices, prices[1:])
        if a and b and abs(a - b) > 0
    ]
    return min(diffs) if diffs else 1e-8


def _median(values: list[float]) -> float:
    cleaned = [float(v) for v in values if v and v > 0]
    if not cleaned:
        return 0.0
    return float(statistics.median(cleaned))


def is_near(price: float, mid: float, near_ratio: float = NEAR_RATIO) -> bool:
    if mid <= 0 or price <= 0:
        return False
    return abs(price - mid) / mid <= near_ratio


def engine_deque_ts_ms(trade: dict) -> int:
    """Engine.trade_deques 里 timestamp 是秒（浮点）；统一成毫秒。"""
    raw = (trade or {}).get("timestamp")
    if raw is None:
        return 0
    try:
        ts = float(raw)
    except (TypeError, ValueError):
        return 0
    if ts <= 0:
        return 0
    # 秒：2026≈1.78e9；万一混进毫秒（≈1.78e12）就不再乘。
    if ts < 1e11:
        return int(ts * 1000)
    return int(ts)


def parse_book_levels(rows) -> list[tuple[float, float]]:
    """只取价、量。ccxt 可能是 [price, qty] 或带第三列的三元组。"""
    out: list[tuple[float, float]] = []
    for row in (rows or [])[:DEPTH_LIMIT]:
        try:
            if not row or len(row) < 2:
                continue
            price = float(row[0])
            qty = float(row[1])
        except (TypeError, ValueError, IndexError):
            continue
        if price > 0 and qty > 0:
            out.append((price, qty))
    return out


def classify_drop(dropped_notional: float, tape_notional: float) -> str:
    """档位变薄对得上该价成交 → eaten；对不上 → pulled。"""
    drop = max(0.0, float(dropped_notional))
    tape = max(0.0, float(tape_notional))
    if drop <= 0:
        return "still"
    frac = tape / drop
    if frac >= EATEN_TAPE_MIN_FRAC:
        return "eaten"
    if frac <= PULLED_TAPE_MAX_FRAC:
        return "pulled"
    return "mixed"


def size_to_fill(peak_notional: float, tape_notional: float) -> float:
    peak = max(0.0, float(peak_notional))
    tape = max(1e-9, float(tape_notional))
    return peak / tape


def bait_min_notional(peak_notional: float) -> float:
    return max(OPPOSITE_MIN_NOTIONAL, OPPOSITE_MIN_FRAC_OF_PEAK * max(0.0, float(peak_notional)))


def bait_price_band(price: float, tick: float) -> float:
    return max(max(0.0, float(tick)) * OPPOSITE_TICKS, abs(float(price)) * OPPOSITE_PRICE_BAND)


def bait_price_left(
    side: str, mid_then: float, mid_now: float, min_frac: float = BAIT_MOVE_FRAC
) -> bool:
    """买墙撤后价要往下离开；卖墙撤后价要往上离开。"""
    then = float(mid_then or 0)
    now = float(mid_now or 0)
    if then <= 0 or now <= 0:
        return False
    if side == "bid":
        return (then - now) / then >= min_frac
    return (now - then) / then >= min_frac


def classify_bait(side: str, buy: float, sell: float, peak_notional: float) -> tuple[str, dict]:
    """看满窗口后的引诱裁决。skip = 成交太碎，不写事件。"""
    buy_n = max(0.0, float(buy))
    sell_n = max(0.0, float(sell))
    total = buy_n + sell_n
    opposite = sell_n if side == "bid" else buy_n
    min_n = bait_min_notional(peak_notional)
    details = {
        "buy_notional": round(buy_n, 4),
        "sell_notional": round(sell_n, 4),
        "opposite_notional": round(opposite, 4),
        "bait_min_notional": round(min_n, 4),
    }
    if total < OPPOSITE_MIN_NOTIONAL and opposite < min_n:
        details["bait_reason"] = "too_small"
        return "skip", details
    ratio_ok = total > 0 and opposite / total >= OPPOSITE_RATIO
    size_ok = opposite >= min_n
    if ratio_ok and size_ok:
        details["bait_reason"] = "confirmed"
        return "bait_confirmed", details
    details["bait_reason"] = "size" if not size_ok else "ratio"
    return "bait_failed", details


def should_emit_flicker(flicker_n: int) -> bool:
    n = int(flicker_n or 0)
    if n < FLICKER_MIN:
        return False
    return n == FLICKER_MIN or n % FLICKER_EMIT_EVERY == 0


def same_bait_cluster(a: dict, b: dict, tick: float) -> bool:
    if str(a.get("side")) != str(b.get("side")):
        return False
    if abs(float(a.get("ts_s") or 0) - float(b.get("ts_s") or 0)) > BAIT_CLUSTER_TS_S:
        return False
    band = bait_price_band(float(a.get("price") or 0), tick)
    return abs(float(a.get("price") or 0) - float(b.get("price") or 0)) <= band


def _event_safe_details(details: dict) -> dict:
    out = {}
    for key, value in (details or {}).items():
        if key in _RAW_BOOK_KEYS:
            continue
        if isinstance(value, (int, float, str, bool)) or value is None:
            out[key] = value
        elif isinstance(value, (list, tuple)) and all(
            isinstance(x, (int, float, str)) for x in value[:12]
        ):
            out[key] = list(value[:12])
    return out


@dataclass
class LiveWall:
    side: str
    price: float
    first_ts_s: float
    last_ts_s: float
    peak_qty: float
    peak_notional: float
    qty: float
    notional: float
    flicker_n: int = 0
    fate: str = "still"
    phase: str = "thick"  # thick | thinned
    bounce_high: float = 0.0
    last_drop_ts_s: float = 0.0
    last_drop_notional: float = 0.0
    last_tape_notional: float = 0.0
    pulled_on_approach: int = 0
    awaiting_replenish: bool = False
    episode_id: str = ""
    episode_event_n: int = 0
    episode_drop_notional: float = 0.0
    episode_pulled_notional: float = 0.0
    episode_eaten_notional: float = 0.0
    episode_mixed_notional: float = 0.0
    replenish_count: int = 0
    last_replenish_ts_s: float = 0.0


@dataclass
class SymbolBook:
    symbol: str
    mid: float = 0.0
    tick: float = 1e-8
    walls: dict[tuple[str, float], LiveWall] = field(default_factory=dict)
    tape: deque = field(default_factory=lambda: deque(maxlen=TAPE_MAXLEN))
    mid_ring: deque = field(default_factory=lambda: deque(maxlen=MID_RING_MAXLEN))
    recent_pulls: deque = field(default_factory=lambda: deque(maxlen=20))
    recent_events: deque = field(default_factory=lambda: deque(maxlen=RECENT_EVENT_MAXLEN))
    pending_opposite: list[dict] = field(default_factory=list)
    memory: dict[tuple[str, float], dict] = field(default_factory=dict)
    last_layering_ts_s: float = 0.0
    last_book_ts_s: float = 0.0
    book_updates: int = 0
    last_tape_drain_ms: int = 0
    # 只保留最近一张原子前 20 档，供纸仓事件即时冻结；不落原始盘口流水。
    latest_bids: tuple[tuple[float, float], ...] = ()
    latest_asks: tuple[tuple[float, float], ...] = ()
    # 每帧是紧凑二进制（约 650B），避免 Python 档位对象把 5 分钟环放大数倍。
    raw_frames: deque = field(default_factory=lambda: deque(maxlen=RAW_RING_MAX_FRAMES))
    frame_ts_ms: deque = field(default_factory=lambda: deque(maxlen=RAW_RING_MAX_FRAMES))
    current_bar: Optional[dict] = None

    def ingest_trade(self, trade: dict) -> None:
        try:
            ts_ms = int(trade.get("timestamp") or 0)
        except (TypeError, ValueError):
            ts_ms = 0
        if ts_ms <= 0:
            ts_ms = int(time.time() * 1000)
        try:
            price = float(trade.get("price") or 0)
            amount = float(trade.get("amount") or 0)
        except (TypeError, ValueError):
            return
        if price <= 0 or amount <= 0:
            return
        side = str(trade.get("side") or "")
        if side not in ("buy", "sell"):
            return
        self.tape.append((ts_ms, price, price * amount, side))

    def opposite_flow_near(
        self, after_ts_s: float, price: float, window_s: float = OPPOSITE_WINDOW_S
    ) -> tuple[float, float]:
        t0_ms = int(after_ts_s * 1000)
        t1_ms = int((after_ts_s + window_s) * 1000)
        band = bait_price_band(price, self.tick)
        buy = sell = 0.0
        for ts_ms, px, notional, side in self.tape:
            if ts_ms < t0_ms or ts_ms > t1_ms:
                continue
            if abs(px - price) > band:
                continue
            if side == "buy":
                buy += notional
            elif side == "sell":
                sell += notional
        return buy, sell

    def tape_notional(
        self,
        price: float,
        t0_s: float,
        t1_s: float,
        *,
        aggressor_side: str | None = None,
    ) -> float:
        """指定价位的主动成交额。

        买墙只应由主动卖吃掉，卖墙只应由主动买吃掉。价格在 3 秒窗内穿越
        同一档时，反方向成交不能拿来给 eaten 充数。
        """
        t0_ms = int(t0_s * 1000)
        t1_ms = int(t1_s * 1000)
        tol = max(self.tick * 0.51, price * 1e-8)
        total = 0.0
        for ts_ms, px, notional, side in self.tape:
            if ts_ms < t0_ms or ts_ms > t1_ms:
                continue
            if aggressor_side and side != aggressor_side:
                continue
            if abs(px - price) <= tol:
                total += notional
        return total

    def bounce_high(self, now_s: float) -> float:
        window = [m for t, m in self.mid_ring if now_s - t <= LIVE_TTL_S and m > 0]
        return max(window) if window else self.mid

    def coverage(self, now_s: float, lookback_s: float) -> tuple[float, Optional[int]]:
        cutoff_ms = int((now_s - max(0.0, lookback_s)) * 1000)
        now_ms = int(now_s * 1000)
        points = [ts for ts in self.frame_ts_ms if cutoff_ms <= ts <= now_ms]
        if len(points) < 2:
            return 0.0, None
        max_gap = max((b - a for a, b in zip(points, points[1:])), default=0)
        return max(0.0, (points[-1] - points[0]) / 1000.0), int(max_gap)

    def coverage_quality(self, now_s: float, lookback_s: float) -> dict:
        cutoff_ms = int((now_s - max(0.0, lookback_s)) * 1000)
        now_ms = int(now_s * 1000)
        points = [ts for ts in self.frame_ts_ms if cutoff_ms <= ts <= now_ms]
        gaps = sorted(b - a for a, b in zip(points, points[1:]))
        p95_gap = None
        if gaps:
            p95_gap = gaps[min(len(gaps) - 1, int((len(gaps) - 1) * 0.95))]
        boundary_missing_ms = (
            max(0, points[0] - cutoff_ms) + max(0, now_ms - points[-1])
            if points else int(max(0.0, lookback_s) * 1000)
        )
        coverage_ratio = max(
            0.0, 1.0 - boundary_missing_ms / max(1.0, lookback_s * 1000.0),
        )
        return {
            "frame_count": len(points),
            "coverage_ratio": coverage_ratio,
            "boundary_missing_ms": boundary_missing_ms,
            "p95_gap_ms": int(p95_gap) if p95_gap is not None else None,
            "max_gap_ms": int(max(gaps)) if gaps else None,
        }


@dataclass
class RawCapture:
    capture_id: str
    symbol: str
    event_kind: str
    event_ts_s: float
    post_until_ts_s: float
    frames: list[tuple[int, bytes]] = field(default_factory=list)


def _normalize_price(price: float, tick: float) -> float:
    if tick <= 0:
        return float(price)
    return round(round(float(price) / tick) * tick, 10)


class WallLedgerObserver:
    """前 20 档事件账本。失败不影响交易。"""

    def __init__(self, state, cfg, store=None) -> None:
        self.state = state
        self.cfg = cfg
        self.store = store
        self.series: dict[str, SymbolBook] = {}
        self.depth_tasks: dict[str, asyncio.Task] = {}
        self.event_pending: list[dict] = []
        self.bar_pending: list[dict] = []
        self.raw_block_pending: list[dict] = []
        self.raw_captures: dict[str, RawCapture] = {}
        self.raw_capture_requests: deque[dict] = deque()
        self.raw_capture_requests_dropped = 0
        self.events_written = 0
        self.bars_written = 0
        self.raw_frames_written = 0
        self.events_dropped = 0
        self.bars_dropped = 0
        self.raw_blocks_dropped = 0
        self.write_failures = 0
        self.unsubscribe_ok = 0
        self.unsubscribe_failures = 0
        self.unsubscribe_pending: deque[str] = deque()
        self._unsubscribe_queued: set[str] = set()
        self.retention_deleted = 0
        self._last_crash_symbols: set[str] = set()
        self.book_updates = 0
        self.book_updates_received = 0
        self.book_updates_coalesced = 0
        self.events_generated = 0
        self.events_suppressed = 0
        self._last_background_process_ts_s: dict[str, float] = {}
        self._timing: dict[str, dict[str, float]] = {}
        self.last_error = ""
        self.last_flush_ts_s = 0.0
        self.last_retention_ts_s = 0.0
        self.collection_started_ts_s = time.time()
        self.running = False
        self.observed_symbols: list[str] = []
        self.transport_role = ""
        self.depth_subscription_mode = "none"
        self.priority_until: dict[str, float] = {}
        self._reconcile_event = asyncio.Event()

    @property
    def enabled(self) -> bool:
        if not bool(getattr(self.cfg, "research_telemetry_enabled", True)):
            return False
        return bool(getattr(self.cfg, "research_wall_ledger_enabled", True))

    @property
    def warmup_top(self) -> int:
        explicit = getattr(self.cfg, "research_wall_ledger_warmup_top", None)
        if explicit is not None:
            try:
                value = int(explicit)
            except (TypeError, ValueError):
                value = 0
            if value > 0:
                return value
        return WARMUP_TOP_DEFAULT

    def target_symbols(self) -> list[str]:
        targets: list[str] = []

        def add(symbol) -> None:
            value = str(symbol or "")
            if value and value not in targets:
                targets.append(value)

        # 先保住最接近决策/持仓的币；墙预算只限制普通预热位。
        for symbol in self.priority_symbols():
            add(symbol)
        for symbol in (getattr(self.state, "warmup_list", None) or [])[:self.warmup_top]:
            add(symbol)
        return targets

    def priority_symbols(self, now_s: Optional[float] = None) -> list[str]:
        """急跌、活跃状态、事件窗和实盘持仓；这些币保留逐帧处理。"""
        targets: list[str] = []

        def add(symbol) -> None:
            value = str(symbol or "")
            if value and value not in targets:
                targets.append(value)

        for symbol in getattr(self.state, "crash_list", None) or []:
            add(symbol)
        now_s = float(now_s if now_s is not None else time.time())
        for symbol, until in list(self.priority_until.items()):
            if float(until or 0.0) >= now_s:
                add(symbol)
            else:
                self.priority_until.pop(symbol, None)
        for symbol, engine_state in (getattr(self.state, "engine_states", None) or {}).items():
            status = getattr(engine_state, "status", None)
            status_name = str(getattr(status, "name", "") or "").upper()
            status_value = str(getattr(status, "value", status) or "")
            if status_name != "IDLE" and status_value not in {"", "空闲等待"}:
                add(symbol)
        for positions_name in ("positions",):
            positions = getattr(self.state, positions_name, None)
            if not isinstance(positions, dict):
                continue
            for key, pos in positions.items():
                add(
                    pos.get("symbol") if isinstance(pos, dict)
                    else getattr(pos, "symbol", key)
                )
        return targets

    def _is_priority_symbol(self, symbol: str, now_s: Optional[float] = None) -> bool:
        return str(symbol or "") in set(self.priority_symbols(now_s))

    def _should_process_depth(self, symbol: str, now_s: Optional[float] = None) -> bool:
        """优先币逐帧；普通预热最多每秒处理一张最新到达快照。"""
        now_s = float(now_s if now_s is not None else time.time())
        self.book_updates_received += 1
        if self._is_priority_symbol(symbol, now_s):
            return True
        last_s = float(self._last_background_process_ts_s.get(symbol) or 0.0)
        if now_s - last_s < BACKGROUND_PROCESS_INTERVAL_S:
            self.book_updates_coalesced += 1
            return False
        self._last_background_process_ts_s[symbol] = now_s
        return True

    def _observe_timing(self, stage: str, started: float) -> None:
        elapsed_ms = max(0.0, (time.perf_counter() - started) * 1000.0)
        row = self._timing.setdefault(stage, {"calls": 0.0, "total_ms": 0.0, "max_ms": 0.0})
        row["calls"] += 1.0
        row["total_ms"] += elapsed_ms
        row["max_ms"] = max(row["max_ms"], elapsed_ms)

    def request_raw_capture(
        self,
        symbol: str,
        event_kind: str,
        *,
        event_ts_s: Optional[float] = None,
        post_s: float = 60.0,
    ) -> Optional[str]:
        """交易热路径只投递轻量请求；冻结/拼包由墙研究协程完成。"""
        if not self.enabled:
            return None
        symbol = str(symbol or "")
        if not symbol:
            return None
        self.priority_until[symbol] = max(
            float(self.priority_until.get(symbol) or 0.0), time.time() + 10 * 60
        )
        self._reconcile_event.set()
        if len(self.raw_capture_requests) >= RAW_CAPTURE_REQUEST_MAX:
            self.raw_capture_requests.popleft()
            self.raw_capture_requests_dropped += 1
        request_id = f"wallreq_{uuid.uuid4().hex[:20]}"
        self.raw_capture_requests.append({
            "request_id": request_id,
            "symbol": symbol,
            "event_kind": str(event_kind or "event"),
            "event_ts_s": float(event_ts_s if event_ts_s is not None else time.time()),
            "post_s": max(0.0, float(post_s)),
        })
        return request_id

    def _drain_raw_capture_requests(self, limit: int = 32) -> None:
        for _ in range(min(max(0, int(limit)), len(self.raw_capture_requests))):
            request = self.raw_capture_requests.popleft()
            self.start_raw_capture(
                request["symbol"],
                request["event_kind"],
                event_ts_s=request["event_ts_s"],
                post_s=request["post_s"],
            )

    @staticmethod
    def _episode_id(symbol: str, side: str, price: float, now_s: float) -> str:
        return f"{symbol}|{side}|{price:.12g}|{int(now_s * 1000)}"

    @staticmethod
    def _pack_book_frame(
        ts_ms: int,
        bids: list[tuple[float, float]],
        asks: list[tuple[float, float]],
    ) -> bytes:
        bid_rows = bids[:DEPTH_LIMIT]
        ask_rows = asks[:DEPTH_LIMIT]
        parts = [struct.pack("<QBB", int(ts_ms), len(bid_rows), len(ask_rows))]
        parts.extend(struct.pack("<dd", float(price), float(qty)) for price, qty in bid_rows)
        parts.extend(struct.pack("<dd", float(price), float(qty)) for price, qty in ask_rows)
        return b"".join(parts)

    @staticmethod
    def _frame_block_payload(frames: list[tuple[int, bytes]]) -> bytes:
        parts: list[bytes] = []
        for _ts_ms, frame in frames:
            if len(frame) > 65535:
                continue
            parts.append(struct.pack("<H", len(frame)))
            parts.append(frame)
        return b"".join(parts)

    def _queue_raw_block(
        self,
        capture: RawCapture,
        phase: str,
        frames: list[tuple[int, bytes]],
    ) -> None:
        if not frames:
            return
        if len(self.raw_block_pending) >= RAW_BLOCK_PENDING_MAX:
            self.raw_block_pending.pop(0)
            self.raw_blocks_dropped += 1
        self.raw_block_pending.append({
            "capture_id": capture.capture_id,
            "symbol": capture.symbol,
            "event_kind": capture.event_kind,
            "event_ts_s": capture.event_ts_s,
            "phase": phase,
            "start_ts_s": frames[0][0] / 1000.0,
            "end_ts_s": frames[-1][0] / 1000.0,
            "frame_count": len(frames),
            "feature_version": FEATURE_VERSION,
            "transport_role": self.transport_role,
            "depth_subscription_mode": self.depth_subscription_mode,
            "payload": self._frame_block_payload(frames),
        })

    def start_raw_capture(
        self,
        symbol: str,
        event_kind: str,
        *,
        event_ts_s: Optional[float] = None,
        post_s: float = 60.0,
    ) -> Optional[str]:
        """冻结 T-150s，并继续收 T+post；仅研究旁路，失败时返回 None。"""
        item = self.series.get(symbol)
        if item is None:
            return None
        now = float(event_ts_s if event_ts_s is not None else time.time())
        # 同币同事件 1 秒内去重，避免单个状态循环反复开相同窗口。
        for cap in self.raw_captures.values():
            if cap.symbol == symbol and cap.event_kind == event_kind and abs(cap.event_ts_s - now) < 1.0:
                return cap.capture_id
        capture = RawCapture(
            capture_id=f"wallcap_{uuid.uuid4().hex[:20]}",
            symbol=symbol,
            event_kind=str(event_kind or "event"),
            event_ts_s=now,
            post_until_ts_s=now + max(0.0, float(post_s)),
        )
        cutoff_ms = int((now - RAW_RING_SECONDS) * 1000)
        pre = [pair for pair in item.raw_frames if cutoff_ms <= pair[0] <= int(now * 1000)]
        self._queue_raw_block(capture, "pre", pre)
        if post_s > 0:
            if len(self.raw_captures) >= RAW_CAPTURE_MAX:
                oldest_id = min(
                    self.raw_captures,
                    key=lambda key: self.raw_captures[key].event_ts_s,
                )
                oldest = self.raw_captures.pop(oldest_id)
                self._queue_raw_block(oldest, "post_partial", oldest.frames)
            self.raw_captures[capture.capture_id] = capture
        return capture.capture_id

    def _record_raw_frame(
        self,
        item: SymbolBook,
        bids: list[tuple[float, float]],
        asks: list[tuple[float, float]],
        now_s: float,
    ) -> None:
        ts_ms = int(now_s * 1000)
        packed = self._pack_book_frame(ts_ms, bids, asks)
        item.raw_frames.append((ts_ms, packed))
        item.frame_ts_ms.append(ts_ms)
        cutoff_ms = ts_ms - int(RAW_RING_SECONDS * 1000)
        while item.raw_frames and item.raw_frames[0][0] < cutoff_ms:
            item.raw_frames.popleft()
        while item.frame_ts_ms and item.frame_ts_ms[0] < cutoff_ms:
            item.frame_ts_ms.popleft()
        completed: list[str] = []
        for capture_id, capture in self.raw_captures.items():
            if capture.symbol != item.symbol:
                continue
            if ts_ms >= int(capture.event_ts_s * 1000):
                capture.frames.append((ts_ms, packed))
            if now_s >= capture.post_until_ts_s:
                self._queue_raw_block(capture, "post", capture.frames)
                completed.append(capture_id)
        for capture_id in completed:
            self.raw_captures.pop(capture_id, None)

    def _accumulate_bar(
        self,
        item: SymbolBook,
        bids: list[tuple[float, float]],
        asks: list[tuple[float, float]],
        events: list[dict],
        now_s: float,
    ) -> None:
        second = int(now_s)
        bar = item.current_bar
        if bar is not None and int(bar.get("ts_s") or 0) != second:
            if len(self.bar_pending) >= BAR_PENDING_MAX:
                self.bar_pending.pop(0)
                self.bars_dropped += 1
            self.bar_pending.append(bar)
            bar = None
        bid5 = sum(price * qty for price, qty in bids[:5])
        ask5 = sum(price * qty for price, qty in asks[:5])
        bid20 = sum(price * qty for price, qty in bids[:20])
        ask20 = sum(price * qty for price, qty in asks[:20])
        if bar is None:
            pool_source, in_crash, rank = self._pool_context(item.symbol)
            bar = {
                "ts_s": second, "symbol": item.symbol, "feature_version": FEATURE_VERSION,
                "open": item.mid, "high": item.mid, "low": item.mid, "close": item.mid,
                "bid5": bid5, "ask5": ask5, "bid20": bid20, "ask20": ask20,
                "obi5": (bid5 - ask5) / (bid5 + ask5) if bid5 + ask5 > 0 else None,
                "obi20": (bid20 - ask20) / (bid20 + ask20) if bid20 + ask20 > 0 else None,
                "spread": (asks[0][0] - bids[0][0]) / item.mid if item.mid > 0 else None,
                "bid_levels": len(bids), "ask_levels": len(asks), "frames": 0,
                "first_frame_ms": int(now_s * 1000), "last_frame_ms": int(now_s * 1000),
                "max_gap_ms": 0, "events": {}, "event_notional": 0.0,
                "pool_source": pool_source, "in_crash": in_crash, "warmup_rank": rank,
            }
            item.current_bar = bar
        previous_ms = int(bar.get("last_frame_ms") or int(now_s * 1000))
        current_ms = int(now_s * 1000)
        bar["high"] = max(float(bar.get("high") or item.mid), item.mid)
        bar["low"] = min(float(bar.get("low") or item.mid), item.mid)
        bar["close"] = item.mid
        bar["bid5"], bar["ask5"], bar["bid20"], bar["ask20"] = bid5, ask5, bid20, ask20
        bar["obi5"] = (bid5 - ask5) / (bid5 + ask5) if bid5 + ask5 > 0 else None
        bar["obi20"] = (bid20 - ask20) / (bid20 + ask20) if bid20 + ask20 > 0 else None
        bar["spread"] = (asks[0][0] - bids[0][0]) / item.mid if item.mid > 0 else None
        bar["bid_levels"], bar["ask_levels"] = len(bids), len(asks)
        bar["frames"] = int(bar.get("frames") or 0) + 1
        bar["last_frame_ms"] = current_ms
        bar["max_gap_ms"] = max(int(bar.get("max_gap_ms") or 0), max(0, current_ms - previous_ms))
        second_start_ms = second * 1000
        trades = []
        for trade in reversed(item.tape):
            if int(trade[0]) < second_start_ms:
                break
            if int(trade[0]) <= current_ms:
                trades.append(trade)
        buy_rows = [row for row in trades if row[3] == "buy"]
        sell_rows = [row for row in trades if row[3] == "sell"]
        bar["buy_notional"] = sum(float(row[2]) for row in buy_rows)
        bar["sell_notional"] = sum(float(row[2]) for row in sell_rows)
        bar["buy_trade_count"] = len(buy_rows)
        bar["sell_trade_count"] = len(sell_rows)
        bar["trade_first_ms"] = min((int(row[0]) for row in trades), default=None)
        bar["trade_last_ms"] = max((int(row[0]) for row in trades), default=None)
        counts = bar["events"]
        for event in events:
            kind = str(event.get("event_kind") or "")
            counts[kind] = int(counts.get(kind) or 0) + 1
            details = event.get("details") if isinstance(event.get("details"), dict) else {}
            bar["event_notional"] += float(details.get("dropped_notional") or 0.0)

    def _new_wall(
        self,
        item: SymbolBook,
        side: str,
        price: float,
        qty: float,
        now_s: float,
        bounce: float,
    ) -> LiveWall:
        notional = price * qty
        return LiveWall(
            side=side,
            price=price,
            first_ts_s=now_s,
            last_ts_s=now_s,
            peak_qty=qty,
            peak_notional=notional,
            qty=qty,
            notional=notional,
            bounce_high=bounce or item.mid,
            episode_id=self._episode_id(item.symbol, side, price, now_s),
        )

    def ingest_trade(self, symbol: str, trade: dict) -> None:
        if not self.enabled or not symbol:
            return
        item = self.series.get(symbol)
        if item is None:
            if symbol not in set(self.target_symbols()):
                return
            item = self.series.setdefault(symbol, SymbolBook(symbol=symbol))
        item.ingest_trade(trade)
        ts_s = engine_deque_ts_ms(trade) / 1000.0
        self._resolve_opposite(item, ts_s if ts_s > 0 else time.time())

    def _drain_engine_tape(self, symbol: Optional[str] = None, *, now_s: Optional[float] = None) -> None:
        """复用 Engine 已收的逐笔，不另开 watch_trades、不进 _on_trade。"""
        deques = getattr(self.state, "trade_deques", None) or {}
        symbols = [symbol] if symbol else list(self.observed_symbols)
        resolve_ts = float(now_s if now_s is not None else time.time())
        for sym in symbols:
            if not sym:
                continue
            tq = deques.get(sym)
            if not tq:
                continue
            item = self.series.setdefault(sym, SymbolBook(symbol=sym))
            last_ms = int(item.last_tape_drain_ms or 0)
            newest = last_ms
            for trade in list(tq):
                ts_ms = engine_deque_ts_ms(trade)
                if ts_ms <= 0 or ts_ms <= last_ms:
                    continue
                normalized = dict(trade)
                normalized["timestamp"] = ts_ms
                item.ingest_trade(normalized)
                if ts_ms > newest:
                    newest = ts_ms
            item.last_tape_drain_ms = newest
            self._resolve_opposite(item, resolve_ts)

    def apply_book(self, symbol: str, book: dict, *, ts_s: Optional[float] = None) -> list[dict]:
        """测试与实盘共用：吃下一张前 20 档快照，只产出事件。"""
        if not self.enabled:
            return []
        total_started = time.perf_counter()
        parse_started = total_started
        now_s = float(ts_s if ts_s is not None else time.time())
        # 先灌磁带再判撤/吃，避免盘口回调比 1s 主循环更早、把被吃记成撤。
        self._drain_engine_tape(symbol, now_s=now_s)
        item = self.series.setdefault(symbol, SymbolBook(symbol=symbol))
        bids = parse_book_levels(book.get("bids"))
        asks = parse_book_levels(book.get("asks"))
        if not bids or not asks:
            return []
        prices = [p for p, _ in bids] + [p for p, _ in asks]
        item.tick = infer_tick(prices)
        mid = (bids[0][0] + asks[0][0]) / 2.0
        item.mid = mid
        item.mid_ring.append((now_s, mid))
        item.last_book_ts_s = now_s
        item.latest_bids = tuple(bids[:DEPTH_LIMIT])
        item.latest_asks = tuple(asks[:DEPTH_LIMIT])
        item.book_updates += 1
        self.book_updates += 1
        self._observe_timing("parse_and_tape", parse_started)
        raw_started = time.perf_counter()
        self._record_raw_frame(item, bids, asks, now_s)
        self._observe_timing("raw_ring", raw_started)
        bounce = item.bounce_high(now_s)
        emitted: list[dict] = []
        scan_started = time.perf_counter()
        emitted.extend(self._scan_side(item, "bid", bids, now_s, bounce))
        emitted.extend(self._scan_side(item, "ask", asks, now_s, bounce))
        emitted.extend(self._expire_far_and_stale(item, now_s))
        emitted.extend(self._detect_layering(item, now_s))
        self._resolve_opposite(item, now_s)
        self._observe_timing("event_scan", scan_started)
        bar_started = time.perf_counter()
        self._accumulate_bar(item, bids, asks, emitted, now_s)
        self._observe_timing("bar", bar_started)
        for event in emitted:
            self._queue_event(event)
        self._observe_timing("book_total", total_started)
        return emitted

    def atomic_book_snapshot(
        self,
        symbol: str,
        *,
        as_of_ts_s: Optional[float] = None,
        max_age_s: float = ATOMIC_BOOK_MAX_AGE_S,
        simulated_notional_usdt: Optional[float] = None,
    ) -> dict:
        """返回同一深度帧的 Top5/Top20和纸仓可执行价；不跨帧、不补零。"""
        as_of = float(as_of_ts_s if as_of_ts_s is not None else time.time())
        item = self.series.get(symbol)
        if item is None or not item.latest_bids or not item.latest_asks:
            return {
                "book_status": "missing", "book_stale": 1, "book_atomic": 0,
                "book_source": "wall_ledger_depth",
            }
        observed = float(item.last_book_ts_s or 0.0)
        age = abs(as_of - observed) if observed > 0 else None
        base = {
            "book_snapshot_id": (
                f"{FEATURE_VERSION}|{symbol}|{int(observed * 1000)}" if observed > 0 else ""
            ),
            "wall_scan_id": (
                f"wall_scan|{symbol}|{int(observed * 1000)}" if observed > 0 else ""
            ),
            "book_source": "wall_ledger_depth",
            "book_source_stage": "wall_ledger_depth",
            "book_feature_version": FEATURE_VERSION,
            "book_observed_ts_s": observed or None,
            "book_age_s": age,
            "bid_level_count": len(item.latest_bids),
            "ask_level_count": len(item.latest_asks),
        }
        if age is None or age > max(0.0, float(max_age_s)) or observed > as_of + 0.001:
            return {
                **base, "book_status": "stale", "book_stale": 1, "book_atomic": 0,
            }
        bids = list(item.latest_bids)
        asks = list(item.latest_asks)
        if not bids or not asks:
            return {
                **base, "book_status": "missing", "book_stale": 1, "book_atomic": 0,
            }
        # 深度不足时对“实际返回档”求和，档数和 partial 明示覆盖；不补零。
        bid5 = sum(price * qty for price, qty in bids[:5]) if bids else None
        ask5 = sum(price * qty for price, qty in asks[:5]) if asks else None
        bid20 = sum(price * qty for price, qty in bids[:20]) if bids else None
        ask20 = sum(price * qty for price, qty in asks[:20]) if asks else None

        def imbalance(bid_n: Optional[float], ask_n: Optional[float]) -> Optional[float]:
            if bid_n is None or ask_n is None or bid_n + ask_n <= 0:
                return None
            return (bid_n - ask_n) / (bid_n + ask_n)

        best_bid = bids[0][0]
        best_ask = asks[0][0]
        mid = (best_bid + best_ask) / 2.0
        complete = len(bids) >= 20 and len(asks) >= 20

        def simulated_vwap(
            levels: list[tuple[float, float]], target_notional: Optional[float],
        ) -> tuple[Optional[float], Optional[float]]:
            target = float(target_notional or 0.0)
            if target <= 0:
                return None, None
            spent = qty_filled = 0.0
            for price, qty in levels:
                available = max(0.0, float(price) * float(qty))
                take = min(available, target - spent)
                if take <= 0:
                    continue
                spent += take
                qty_filled += take / float(price)
                if spent >= target - 1e-9:
                    break
            return (
                spent / qty_filled if qty_filled > 0 else None,
                min(1.0, spent / target) if target > 0 else None,
            )

        buy_vwap, buy_fill_ratio = simulated_vwap(asks, simulated_notional_usdt)
        sell_vwap, sell_fill_ratio = simulated_vwap(bids, simulated_notional_usdt)
        return {
            **base,
            "book_status": "ok" if complete else "partial",
            "book_stale": 0,
            "book_atomic": 1,
            "best_bid_price": best_bid,
            "best_ask_price": best_ask,
            "spread_ratio": (best_ask - best_bid) / mid if mid > 0 else None,
            "bid_notional_top5_usdt": bid5,
            "ask_notional_top5_usdt": ask5,
            "order_book_imbalance_top5_ratio": imbalance(bid5, ask5),
            "bid_notional_top20_usdt": bid20,
            "ask_notional_top20_usdt": ask20,
            "order_book_imbalance_top20_ratio": imbalance(bid20, ask20),
            "bid_top20_max_distance_ratio": (
                (best_bid - bids[-1][0]) / best_bid if bids and best_bid > 0 else None
            ),
            "ask_top20_max_distance_ratio": (
                (asks[-1][0] - best_ask) / best_ask if asks and best_ask > 0 else None
            ),
            "simulated_notional_usdt": (
                float(simulated_notional_usdt)
                if simulated_notional_usdt is not None else None
            ),
            "paper_buy_vwap_price": buy_vwap,
            "paper_sell_vwap_price": sell_vwap,
            "paper_buy_fill_ratio": buy_fill_ratio,
            "paper_sell_fill_ratio": sell_fill_ratio,
            "paper_execution_model": "depth_vwap_20",
        }

    def _scan_side(
        self,
        item: SymbolBook,
        side: str,
        levels: list[tuple[float, float]],
        now_s: float,
        bounce: float,
    ) -> list[dict]:
        events: list[dict] = []
        qty_map = {
            _normalize_price(px, item.tick): qty
            for px, qty in levels
            if px > 0 and qty > 0
        }
        notionals = [px * qty for px, qty in qty_map.items()]
        median_n = _median(notionals)
        live_keys = set()
        for px, qty in qty_map.items():
            notional = px * qty
            rel = (notional / median_n) if median_n > 0 else 0.0
            thick = (
                is_near(px, item.mid)
                and rel >= THICK_MULT
                and notional >= MIN_WALL_NOTIONAL
            )
            key = (side, px)
            wall = item.walls.get(key)
            if thick:
                live_keys.add(key)
                if (
                    wall is not None
                    and wall.phase == "thinned"
                    and wall.last_drop_ts_s > 0
                    and now_s - wall.last_drop_ts_s > EPISODE_REOPEN_GAP_S
                ):
                    # 离开一个对手盘裁决窗后再出现，视为新墙，不继承旧墙累计量。
                    wall = None
                    item.walls.pop(key, None)
                if wall is None:
                    wall = self._new_wall(item, side, px, qty, now_s, bounce)
                    item.walls[key] = wall
                    events.append(self._make_event(
                        item, wall, "appeared", now_s,
                        details={"rel_thickness": round(rel, 4), "neighbor_median": median_n},
                    ))
                    self._remember(item, wall, now_s)
                else:
                    if wall.phase == "thinned" and wall.awaiting_replenish:
                        if qty >= wall.last_drop_notional / max(px, 1e-12) * ICEBERG_REPLENISH_FRAC:
                            wall.fate = "iceberg"
                            wall.awaiting_replenish = False
                            wall.phase = "thick"
                            wall.replenish_count += 1
                            wall.last_replenish_ts_s = now_s
                            events.append(self._make_event(
                                item, wall, "iceberg", now_s,
                                details={"rel_thickness": round(rel, 4)},
                            ))
                    elif wall.phase == "thinned":
                        wall.flicker_n += 1
                        wall.replenish_count += 1
                        wall.last_replenish_ts_s = now_s
                        wall.phase = "thick"
                        if should_emit_flicker(wall.flicker_n):
                            events.append(self._make_event(
                                item, wall, "flicker", now_s,
                                details={"rel_thickness": round(rel, 4)},
                            ))
                    wall.last_ts_s = now_s
                    wall.qty = qty
                    wall.notional = notional
                    wall.peak_qty = max(wall.peak_qty, qty)
                    wall.peak_notional = max(wall.peak_notional, notional)
                    wall.bounce_high = max(wall.bounce_high, bounce or item.mid)
                    wall.awaiting_replenish = False
                    self._remember(item, wall, now_s)
            elif wall is not None:
                events.extend(self._handle_thin(item, wall, qty, now_s, median_n))
                live_keys.add(key)
        for key, wall in list(item.walls.items()):
            if wall.side != side or key in live_keys:
                continue
            events.extend(self._handle_thin(
                item, wall, 0.0, now_s, median_n, left_visible_book=True,
            ))
            if wall.qty <= 0 and now_s - wall.last_ts_s > LIVE_TTL_S:
                item.walls.pop(key, None)
        return events

    def _handle_thin(
        self,
        item: SymbolBook,
        wall: LiveWall,
        new_qty: float,
        now_s: float,
        median_n: float,
        *,
        left_visible_book: bool = False,
    ) -> list[dict]:
        events: list[dict] = []
        old_qty = wall.qty
        if old_qty <= 0:
            return events
        drop_qty = old_qty - max(0.0, new_qty)
        if wall.phase == "thinned" and new_qty <= 0:
            wall.last_ts_s = now_s
            return events
        if drop_qty < old_qty * QTY_DROP_FRAC and new_qty > 0:
            wall.qty = new_qty
            wall.notional = new_qty * wall.price
            wall.last_ts_s = now_s
            return events
        dropped_notional = drop_qty * wall.price
        aggressor_side = "sell" if wall.side == "bid" else "buy"
        tape_n = item.tape_notional(
            wall.price,
            now_s - 3.0,
            now_s + 0.05,
            aggressor_side=aggressor_side,
        )
        fate = classify_drop(dropped_notional, tape_n)
        wall.last_drop_ts_s = now_s
        wall.last_drop_notional = dropped_notional
        wall.last_tape_notional = tape_n
        wall.episode_drop_notional += dropped_notional
        wall.qty = max(0.0, new_qty)
        wall.notional = wall.qty * wall.price
        wall.last_ts_s = now_s
        approaching = self._approaching(item, wall, now_s)
        if approaching and fate == "pulled":
            wall.pulled_on_approach = 1
        if fate == "eaten":
            wall.fate = "eaten"
            wall.episode_eaten_notional += dropped_notional
            wall.phase = "thinned"
            wall.awaiting_replenish = True
            events.append(self._make_event(
                item, wall, "eaten", now_s,
                details={
                    "dropped_notional": round(dropped_notional, 4),
                    "tape_notional": round(tape_n, 4),
                    "aggressor_side": aggressor_side,
                    "size_to_fill": round(size_to_fill(wall.peak_notional, tape_n), 4),
                    "approach": int(approaching),
                    "left_visible_book": int(left_visible_book),
                    "neighbor_median": median_n,
                },
            ))
        elif fate == "pulled":
            wall.fate = "pulled"
            wall.episode_pulled_notional += dropped_notional
            wall.phase = "thinned"
            wall.awaiting_replenish = False
            events.append(self._make_event(
                item, wall, "pulled", now_s,
                details={
                    "dropped_notional": round(dropped_notional, 4),
                    "tape_notional": round(tape_n, 4),
                    "aggressor_side": aggressor_side,
                    "size_to_fill": round(size_to_fill(wall.peak_notional, tape_n), 4),
                    "approach": int(approaching),
                    "pulled_on_approach": wall.pulled_on_approach,
                    "left_visible_book": int(left_visible_book),
                    "neighbor_median": median_n,
                },
            ))
            item.recent_pulls.append((now_s, wall.side, wall.price, wall.peak_notional))
            if not left_visible_book:
                item.pending_opposite.append({
                    "ts_s": now_s,
                    "side": wall.side,
                    "price": wall.price,
                    "peak_notional": wall.peak_notional,
                    "flicker_n": wall.flicker_n,
                    "bounce_high": wall.bounce_high,
                    "mid_at_pull": item.mid,
                    "resolved": False,
                })
        else:
            wall.fate = "mixed"
            wall.phase = "thinned"
            wall.episode_mixed_notional += dropped_notional
            events.append(self._make_event(
                item, wall, "mixed", now_s,
                details={
                    "dropped_notional": round(dropped_notional, 4),
                    "tape_notional": round(tape_n, 4),
                    "aggressor_side": aggressor_side,
                    "approach": int(approaching),
                    "left_visible_book": int(left_visible_book),
                    "neighbor_median": median_n,
                },
            ))
        self._remember(item, wall, now_s)
        return events

    def _approaching(self, item: SymbolBook, wall: LiveWall, now_s: float) -> bool:
        recent = [(t, m) for t, m in item.mid_ring if now_s - t <= 15 and m > 0]
        if len(recent) < 2:
            return False
        dist_now = abs(item.mid - wall.price)
        dist_old = abs(recent[0][1] - wall.price)
        closed = dist_old - dist_now
        if closed <= 0:
            return False
        need = max(item.tick * APPROACH_MIN_TICKS, dist_old * APPROACH_CLOSE_FRAC)
        if closed < need:
            return False
        if wall.side == "bid":
            return item.mid > wall.price and recent[0][1] > item.mid
        return item.mid < wall.price and recent[0][1] < item.mid

    def _detect_layering(self, item: SymbolBook, now_s: float) -> list[dict]:
        if now_s - item.last_layering_ts_s < 5.0:
            return []
        cutoff = now_s - LAYERING_MS / 1000.0
        by_side: dict[str, list[tuple[float, float]]] = {"bid": [], "ask": []}
        for row in item.recent_pulls:
            ts_s, side, price = row[0], row[1], row[2]
            peak = float(row[3]) if len(row) > 3 else 0.0
            if ts_s >= cutoff:
                by_side[side].append((price, peak))
        events = []
        for side, rows in by_side.items():
            uniq = sorted({px for px, _ in rows})
            if len(uniq) < LAYERING_N:
                continue
            span = uniq[-1] - uniq[0]
            if span > item.tick * 6:
                continue
            peak_n = max((pk for _, pk in rows), default=0.0)
            item.last_layering_ts_s = now_s
            wall_like = LiveWall(
                side=side,
                price=uniq[0],
                first_ts_s=now_s,
                last_ts_s=now_s,
                peak_qty=0.0,
                peak_notional=peak_n,
                qty=0.0,
                notional=0.0,
                fate="pulled",
                bounce_high=item.bounce_high(now_s),
            )
            events.append(
                self._make_event(
                    item, wall_like, "layering", now_s,
                    details={"layer_prices": uniq[:8], "count": len(uniq)},
                )
            )
        return events

    def _cluster_due_pending(self, due: list[dict], tick: float) -> list[list[dict]]:
        ordered = sorted(due, key=lambda p: -float(p.get("peak_notional") or 0))
        clusters: list[list[dict]] = []
        for pending in ordered:
            placed = False
            for cluster in clusters:
                if same_bait_cluster(pending, cluster[0], tick):
                    cluster.append(pending)
                    placed = True
                    break
            if not placed:
                clusters.append([pending])
        return clusters

    def _resolve_opposite(self, item: SymbolBook, now_s: float) -> None:
        still: list[dict] = []
        due: list[dict] = []
        for pending in item.pending_opposite:
            if pending.get("resolved"):
                continue
            age = now_s - float(pending["ts_s"])
            if age < OPPOSITE_WINDOW_S:
                still.append(pending)
                continue
            due.append(pending)
        for cluster in self._cluster_due_pending(due, item.tick):
            winner = cluster[0]
            for pending in cluster:
                pending["resolved"] = True
            buy, sell = item.opposite_flow_near(winner["ts_s"], winner["price"])
            kind, details = classify_bait(
                winner["side"], buy, sell, float(winner.get("peak_notional") or 0),
            )
            if kind == "skip":
                continue
            mid_then = float(winner.get("mid_at_pull") or 0)
            moved = bait_price_left(winner["side"], mid_then, item.mid)
            details["mid_at_pull"] = round(mid_then, 8)
            details["mid_now"] = round(float(item.mid or 0), 8)
            details["price_left"] = int(moved)
            details["cluster_n"] = len(cluster)
            if kind == "bait_confirmed" and not moved:
                kind = "bait_failed"
                details["bait_reason"] = "no_move"
            wall_like = LiveWall(
                side=winner["side"],
                price=winner["price"],
                first_ts_s=winner["ts_s"],
                last_ts_s=now_s,
                peak_qty=0.0,
                peak_notional=winner["peak_notional"],
                qty=0.0,
                notional=0.0,
                flicker_n=winner["flicker_n"],
                fate="pulled",
                bounce_high=winner["bounce_high"],
            )
            event = self._make_event(item, wall_like, kind, now_s, details=details)
            event["opposite_follow"] = 1 if kind == "bait_confirmed" else 0
            self._queue_event(event)
        item.pending_opposite = still

    def _expire_far_and_stale(self, item: SymbolBook, now_s: float) -> list[dict]:
        events = []
        for key, mem in list(item.memory.items()):
            price = float(mem.get("price") or 0)
            if item.mid > 0 and price > 0 and abs(price - item.mid) / item.mid > FAR_EXPIRE_RATIO:
                mem["expired"] = 1
            if now_s - float(mem.get("ts_s") or 0) > EVENT_RETENTION_S:
                item.memory.pop(key, None)
        for key, wall in list(item.walls.items()):
            if now_s - wall.last_ts_s > LIVE_TTL_S:
                item.walls.pop(key, None)
        return events

    def _remember(self, item: SymbolBook, wall: LiveWall, now_s: float) -> None:
        key = (wall.side, wall.price)
        prev = item.memory.get(key) or {}
        if str(prev.get("episode_id") or "") != str(wall.episode_id or ""):
            prev = {}
        item.memory[key] = {
            "side": wall.side,
            "price": wall.price,
            "peak_notional": max(float(prev.get("peak_notional") or 0), wall.peak_notional),
            "flicker_n": max(int(prev.get("flicker_n") or 0), wall.flicker_n),
            "fate": wall.fate,
            "bounce_high": max(float(prev.get("bounce_high") or 0), wall.bounce_high),
            "ts_s": now_s,
            "expired": 0,
            "episode_id": wall.episode_id,
            "episode_drop_notional": wall.episode_drop_notional,
            "episode_pulled_notional": wall.episode_pulled_notional,
            "episode_eaten_notional": wall.episode_eaten_notional,
            "episode_mixed_notional": wall.episode_mixed_notional,
            "replenish_count": wall.replenish_count,
        }

    def _pool_context(self, symbol: str) -> tuple[str, int, Optional[int]]:
        crash = list(getattr(self.state, "crash_list", None) or [])
        warmup = list(getattr(self.state, "warmup_list", None) or [])
        in_crash = int(symbol in set(crash))
        rank = warmup.index(symbol) + 1 if symbol in warmup else None
        discovery = (getattr(self.state, "pool_discovery_meta", None) or {}).get(symbol) or {}
        pool_source = str(discovery.get("source") or ("crash_pool" if in_crash else "warmup_pool"))
        return pool_source, in_crash, rank

    def _make_event(
        self,
        item: SymbolBook,
        wall: LiveWall,
        kind: str,
        now_s: float,
        *,
        details: Optional[dict] = None,
    ) -> dict:
        pool_source, in_crash, rank = self._pool_context(item.symbol)
        if not wall.episode_id:
            wall.episode_id = self._episode_id(item.symbol, wall.side, wall.price, wall.first_ts_s)
        wall.episode_event_n += 1
        event_details = dict(details or {})
        event_details.update({
            "wall_episode_id": wall.episode_id,
            "episode_event_n": wall.episode_event_n,
            "episode_age_s": round(max(0.0, now_s - wall.first_ts_s), 4),
            "episode_drop_notional": round(wall.episode_drop_notional, 4),
            "episode_pulled_notional": round(wall.episode_pulled_notional, 4),
            "episode_eaten_notional": round(wall.episode_eaten_notional, 4),
            "episode_mixed_notional": round(wall.episode_mixed_notional, 4),
            "replenish_count": wall.replenish_count,
        })
        return {
            "symbol": item.symbol,
            "side": wall.side,
            "price": wall.price,
            "event_kind": kind,
            "peak_notional": wall.peak_notional,
            "flicker_n": wall.flicker_n,
            "fate": wall.fate,
            "bounce_high": wall.bounce_high,
            "opposite_follow": 0,
            "ts_s": now_s,
            "mid_price": item.mid,
            "pool_source": pool_source,
            "in_crash": in_crash,
            "warmup_rank": rank,
            "feature_version": FEATURE_VERSION,
            "details": _event_safe_details(event_details),
        }

    def _queue_event(self, event: dict) -> None:
        self.events_generated += 1
        symbol = str(event.get("symbol") or "")
        item = self.series.get(symbol)
        if item is not None:
            item.recent_events.append(dict(event))
        kind = str(event.get("event_kind") or "")
        # 普通预热只落终态/判定事件；appeared/flicker 仍留内存供 120 秒摘要。
        persist = kind in TERMINAL_EVENT_KINDS or self._is_priority_symbol(symbol)
        if not persist:
            self.events_suppressed += 1
            return
        if len(self.event_pending) >= EVENT_PENDING_MAX:
            self.event_pending.pop(0)
            self.events_dropped += 1
        self.event_pending.append(event)

    def paper_wall_summary(
        self,
        symbol: str,
        entry_price: float,
        *,
        now_s: Optional[float] = None,
        lookback_s: float = PAPER_SUMMARY_LOOKBACK_S,
        band_ratio: float = PAPER_SUMMARY_BAND_RATIO,
    ) -> dict:
        """冻结给纸仓的墙摘要；只读内存，不查库、不参与交易。"""
        now = float(now_s if now_s is not None else time.time())
        entry = float(entry_price or 0.0)
        out = {
            "schema": "paper_wall_summary_v2",
            "feature_version": FEATURE_VERSION,
            "collected_ts_s": now,
            "lookback_s": float(lookback_s),
            "band_ratio": float(band_ratio),
            "symbol": symbol,
            "entry_price": entry,
            "input_valid": 0,
            "invalid_reason": "not_observed",
        }
        item = self.series.get(symbol)
        if item is None or entry <= 0:
            return out
        book_age = max(0.0, now - float(item.last_book_ts_s or 0.0)) if item.last_book_ts_s else None
        out["book_age_s"] = book_age
        if book_age is None or book_age > PAPER_SUMMARY_MAX_BOOK_AGE_S:
            out["invalid_reason"] = "book_stale"
            return out
        history = item.coverage_quality(now, float(lookback_s))
        out["book_history_frame_count"] = history["frame_count"]
        out["book_history_coverage_ratio"] = history["coverage_ratio"]
        out["book_history_boundary_missing_ms"] = history["boundary_missing_ms"]
        out["book_history_p95_gap_ms"] = history["p95_gap_ms"]
        out["book_history_max_gap_ms"] = history["max_gap_ms"]
        min_frames = max(2, int(float(lookback_s) * RAW_FRAME_RATE_MIN_HZ))
        if (
            history["coverage_ratio"] < RAW_COVERAGE_RATIO_MIN
            or history["frame_count"] < min_frames
        ):
            out["invalid_reason"] = "book_history_incomplete"
            return out
        if (
            history["p95_gap_ms"] is None
            or history["p95_gap_ms"] > RAW_GAP_MAX_MS
            or history["max_gap_ms"] is None
            or history["max_gap_ms"] > RAW_ISOLATED_GAP_MAX_MS
        ):
            out["invalid_reason"] = "book_history_gap"
            return out
        out["input_valid"] = 1
        out["invalid_reason"] = ""
        out["mid_price"] = float(item.mid or 0.0) or None

        cutoff = now - max(0.0, float(lookback_s))
        episodes: dict[str, dict] = {}
        for event in item.recent_events:
            ts_s = float(event.get("ts_s") or 0.0)
            price = float(event.get("price") or 0.0)
            if ts_s < cutoff or ts_s > now or price <= 0:
                continue
            if abs(price - entry) / entry > max(0.0, float(band_ratio)):
                continue
            kind = str(event.get("event_kind") or "")
            if kind not in {"pulled", "eaten", "mixed", "iceberg", "flicker"}:
                continue
            details = event.get("details") if isinstance(event.get("details"), dict) else {}
            episode_id = str(details.get("wall_episode_id") or f"legacy|{event.get('side')}|{price}|{ts_s}")
            row = episodes.setdefault(episode_id, {
                "side": str(event.get("side") or ""),
                "price": price,
                "pulled": 0.0,
                "eaten": 0.0,
                "mixed": 0.0,
                "replenish_count": 0,
                "pulled_on_approach": 0,
            })
            # 窗口摘要累加本次 delta，不抄 episode 的历史累计，避免把 120 秒前的量带进来。
            dropped = float(details.get("dropped_notional") or 0.0)
            if kind == "pulled":
                row["pulled"] += dropped
            elif kind == "eaten":
                row["eaten"] += dropped
            elif kind == "mixed":
                row["mixed"] += dropped
            row["replenish_count"] = max(row["replenish_count"], int(details.get("replenish_count") or 0))
            row["pulled_on_approach"] = max(
                row["pulled_on_approach"], int(details.get("pulled_on_approach") or 0),
            )

        for side in ("bid", "ask"):
            rows = [row for row in episodes.values() if row["side"] == side]
            pulled = sum(row["pulled"] for row in rows)
            eaten = sum(row["eaten"] for row in rows)
            mixed = sum(row["mixed"] for row in rows)
            decided = pulled + eaten
            out[f"{side}_episode_count"] = len(rows)
            out[f"{side}_pulled_notional_usdt"] = round(pulled, 4)
            out[f"{side}_eaten_notional_usdt"] = round(eaten, 4)
            out[f"{side}_mixed_notional_usdt"] = round(mixed, 4)
            out[f"{side}_eat_share"] = eaten / decided if decided > 0 else None
            out[f"{side}_replenish_count"] = sum(row["replenish_count"] for row in rows)
            out[f"{side}_pulled_on_approach_count"] = sum(
                row["pulled_on_approach"] for row in rows
            )

        def nearest(side: str) -> Optional[LiveWall]:
            walls = [
                wall for wall in item.walls.values()
                if wall.side == side and wall.qty > 0 and (
                    (side == "bid" and wall.price <= entry)
                    or (side == "ask" and wall.price >= entry)
                )
            ]
            return min(walls, key=lambda wall: abs(wall.price - entry), default=None)

        for side in ("bid", "ask"):
            wall = nearest(side)
            if wall is None:
                out[f"nearest_{side}_wall"] = None
                continue
            out[f"nearest_{side}_wall"] = {
                "episode_id": wall.episode_id,
                "price": wall.price,
                "distance_ratio": abs(wall.price - entry) / entry,
                "notional_usdt": wall.notional,
                "peak_notional_usdt": wall.peak_notional,
                "age_s": max(0.0, now - wall.first_ts_s),
                "fate": wall.fate,
                "replenish_count": wall.replenish_count,
            }

        bid_eaten = float(out.get("bid_eaten_notional_usdt") or 0.0)
        bid_pulled = float(out.get("bid_pulled_notional_usdt") or 0.0)
        active_bid = out.get("nearest_bid_wall")
        if active_bid and int(active_bid.get("replenish_count") or 0) > 0 and bid_eaten > 0:
            state = "eaten_replenished_held"
        elif int(out.get("bid_pulled_on_approach_count") or 0) > 0 and bid_eaten <= 0:
            state = "pulled_before_touch"
        elif bid_eaten > 0 and not active_bid:
            state = "eaten_and_not_held"
        elif bid_pulled > 0 or bid_eaten > 0:
            state = "mixed_or_unconfirmed"
        else:
            state = "no_decided_bid_episode"
        out["bid_wall_state"] = state
        return out

    def health(self) -> dict:
        crash_n = len(getattr(self.state, "crash_list", None) or [])
        switch_on = bool(getattr(self.cfg, "research_wall_ledger_enabled", True))
        telemetry_on = bool(getattr(self.cfg, "research_telemetry_enabled", True))
        raw_frames = sum(len(item.raw_frames) for item in self.series.values())
        raw_bytes = sum(
            sum(len(frame) + 2 for _ts, frame in item.raw_frames)
            for item in self.series.values()
        )
        incomplete = 0
        for symbol in self.observed_symbols:
            item = self.series.get(symbol)
            if item is None:
                incomplete += 1
                continue
            history = item.coverage_quality(time.time(), PAPER_SUMMARY_LOOKBACK_S)
            if (
                history["coverage_ratio"] < RAW_COVERAGE_RATIO_MIN
                or history["frame_count"] < int(
                    PAPER_SUMMARY_LOOKBACK_S * RAW_FRAME_RATE_MIN_HZ
                )
                or history["p95_gap_ms"] is None
                or history["p95_gap_ms"] > RAW_GAP_MAX_MS
                or history["max_gap_ms"] is None
                or history["max_gap_ms"] > RAW_ISOLATED_GAP_MAX_MS
            ):
                incomplete += 1
        timing = {
            stage: {
                "calls": int(row["calls"]),
                "avg_ms": round(row["total_ms"] / row["calls"], 4) if row["calls"] else 0.0,
                "max_ms": round(row["max_ms"], 4),
            }
            for stage, row in self._timing.items()
        }
        return {
            "enabled": self.enabled,
            "switch_on": switch_on,
            "telemetry_on": telemetry_on,
            "running": self.running,
            "feature_version": FEATURE_VERSION,
            "observed_symbol_count": len(self.observed_symbols),
            "priority_symbol_count": len(self.priority_symbols()),
            "crash_symbol_count": crash_n,
            "warmup_top": self.warmup_top,
            "book_updates": self.book_updates,
            "book_updates_received": self.book_updates_received,
            "book_updates_coalesced": self.book_updates_coalesced,
            "events_generated": self.events_generated,
            "events_suppressed": self.events_suppressed,
            "events_written": self.events_written,
            "bars_written": self.bars_written,
            "raw_frames_written": self.raw_frames_written,
            "events_dropped": self.events_dropped,
            "bars_dropped": self.bars_dropped,
            "raw_blocks_dropped": self.raw_blocks_dropped,
            "pending_event_count": len(self.event_pending),
            "pending_bar_count": len(self.bar_pending),
            "pending_raw_block_count": len(self.raw_block_pending),
            "pending_raw_capture_request_count": len(self.raw_capture_requests),
            "raw_capture_requests_dropped": self.raw_capture_requests_dropped,
            "active_raw_capture_count": len(self.raw_captures),
            "raw_ring_frame_count": raw_frames,
            "raw_ring_bytes": raw_bytes,
            "history_incomplete_symbol_count": incomplete,
            "unsubscribe_pending_count": len(self.unsubscribe_pending),
            "unsubscribe_ok": self.unsubscribe_ok,
            "unsubscribe_failures": self.unsubscribe_failures,
            "retention_deleted": self.retention_deleted,
            "collection_started_ts_s": getattr(self, "collection_started_ts_s", None),
            "write_failures": self.write_failures,
            "last_error": self.last_error,
            "depth_subscription_mode": self.depth_subscription_mode,
            "transport_role": self.transport_role,
            "subscribed_symbol_count": len(self.depth_tasks),
            "stage_timing_ms": timing,
        }

    async def flush(self, *, force: bool = False) -> int:
        if self.store is None:
            return 0
        now_s = time.time()
        pending_n = len(self.event_pending) + len(self.bar_pending) + len(self.raw_block_pending)
        if not pending_n and not force:
            return 0
        if (
            not force
            and now_s - self.last_flush_ts_s < FLUSH_INTERVAL_S
            and pending_n < FLUSH_PENDING_MIN
        ):
            return 0
        if force:
            for item in self.series.values():
                if item.current_bar is not None:
                    self.bar_pending.append(item.current_bar)
                    item.current_bar = None
        batch = self.event_pending[:]
        bars = self.bar_pending[:]
        raw_blocks = self.raw_block_pending[:]
        self.event_pending.clear()
        self.bar_pending.clear()
        self.raw_block_pending.clear()
        total = 0
        if batch:
            try:
                from core.research import config_hash, current_code_version
                cfg_hash = config_hash(self.cfg, "r45") if self.cfg is not None else ""
                code_ver = current_code_version()
                for event in batch:
                    event.setdefault("config_hash", cfg_hash)
                    event.setdefault("config_hash_schema", "trading_cfg_v1")
                    event.setdefault("code_version", code_ver)
                    event.setdefault("feature_version", FEATURE_VERSION)
                writer = getattr(self.store, "record_wall_event_block", None)
                if not callable(writer):
                    writer = self.store.record_wall_events
                started = time.perf_counter()
                written = await asyncio.to_thread(writer, batch)
                self._observe_timing("write_events", started)
                self.events_written += int(written or 0)
                total += int(written or 0)
            except Exception as exc:
                self.write_failures += 1
                self.last_error = f"write_events:{exc}"
                self.event_pending = batch + self.event_pending
                log.warning("墙事件块写入失败（不影响交易）: %s", exc)
        if bars:
            try:
                writer = getattr(self.store, "record_wall_bar_block", None)
                if callable(writer):
                    started = time.perf_counter()
                    written = await asyncio.to_thread(writer, bars)
                    self._observe_timing("write_bars", started)
                    self.bars_written += int(written or 0)
                    total += int(written or 0)
            except Exception as exc:
                self.write_failures += 1
                self.last_error = f"write_bars:{exc}"
                self.bar_pending = bars + self.bar_pending
                log.warning("墙 1 秒条写入失败（不影响交易）: %s", exc)
        for index, block in enumerate(raw_blocks):
            try:
                writer = getattr(self.store, "record_wall_raw_frame_block", None)
                if callable(writer):
                    started = time.perf_counter()
                    written = await asyncio.to_thread(writer, block)
                    self._observe_timing("write_raw", started)
                    self.raw_frames_written += int(written or 0)
                    total += int(written or 0)
            except Exception as exc:
                self.write_failures += 1
                self.last_error = f"write_raw_window:{exc}"
                self.raw_block_pending = raw_blocks[index:] + self.raw_block_pending
                log.warning("墙事件原始窗写入失败（不影响交易）: %s", exc)
                break
        if batch or bars or raw_blocks:
            self.last_flush_ts_s = now_s
        return total

    @staticmethod
    def _subscription_delta(previous, targets) -> tuple[list[str], list[str]]:
        """只对集合差量增删；排序变化不算重订。"""
        prev = [str(symbol) for symbol in (previous or []) if symbol]
        nxt = [str(symbol) for symbol in (targets or []) if symbol]
        prev_set = set(prev)
        nxt_set = set(nxt)
        added = [symbol for symbol in nxt if symbol not in prev_set]
        removed = [symbol for symbol in prev if symbol not in nxt_set]
        return added, removed

    async def _watch_depth(self, exchange, symbol: str) -> None:
        retry = 0
        watch_one = getattr(exchange, "watch_order_book", None)
        watch_many = getattr(exchange, "watch_order_book_for_symbols", None)
        while self.enabled and symbol in set(self.observed_symbols):
            try:
                if callable(watch_one):
                    book = await watch_one(symbol, DEPTH_LIMIT)
                elif callable(watch_many):
                    book = await watch_many([symbol], DEPTH_LIMIT)
                else:
                    self.last_error = "depth:watch_order_book_unavailable"
                    await asyncio.sleep(5)
                    continue
                retry = 0
                now_s = time.time()
                if not self._should_process_depth(symbol, now_s):
                    continue
                self.apply_book(symbol, book or {})
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                retry += 1
                self.last_error = f"depth:{symbol}:{exc}"
                await asyncio.sleep(min(2 ** retry, 30))

    async def _stop_depth_task(self, symbol: str) -> None:
        task = self.depth_tasks.pop(symbol, None)
        if task is None:
            return
        await abandon_cancelled_tasks([task])

    def _queue_unsubscribe(self, symbol: str) -> None:
        if not symbol or symbol in self._unsubscribe_queued:
            return
        self._unsubscribe_queued.add(symbol)
        self.unsubscribe_pending.append(symbol)

    async def _drain_unsubscribes(self, exchange, limit: int = 5) -> None:
        """显式退订，限速发送控制帧，避免移出池后只停消费者却留下幽灵流。"""
        if exchange is None:
            return
        unwatch = getattr(exchange, "un_watch_order_book", None)
        unwatch_many = getattr(exchange, "un_watch_order_book_for_symbols", None)
        if not callable(unwatch) and not callable(unwatch_many):
            missing = len(self.unsubscribe_pending)
            self.unsubscribe_failures += missing
            self.unsubscribe_pending.clear()
            self._unsubscribe_queued.clear()
            if missing:
                self.last_error = "unsubscribe:exchange_method_unavailable"
            return
        for _ in range(min(max(0, int(limit)), len(self.unsubscribe_pending))):
            symbol = self.unsubscribe_pending.popleft()
            self._unsubscribe_queued.discard(symbol)
            try:
                if callable(unwatch):
                    result = unwatch(symbol)
                else:
                    result = unwatch_many([symbol])
                if asyncio.iscoroutine(result) or isinstance(result, asyncio.Future):
                    await wait_or_abandon(result, WALL_UNSUBSCRIBE_TIMEOUT_S)
                self.unsubscribe_ok += 1
            except Exception as exc:
                self.unsubscribe_failures += 1
                self.last_error = f"unsubscribe:{symbol}:{exc}"

    async def _reconcile(self, exchange) -> None:
        targets = self.target_symbols() if self.enabled else []
        target_set = set(targets)
        previous = list(self.observed_symbols)
        _added, removed = self._subscription_delta(previous, targets)
        crash_now = set(getattr(self.state, "crash_list", None) or [])
        promoted = crash_now - self._last_crash_symbols
        if target_set & self._unsubscribe_queued:
            self._unsubscribe_queued.difference_update(target_set)
            self.unsubscribe_pending = deque(
                symbol for symbol in self.unsubscribe_pending if symbol not in target_set
            )
        # 先改观察名单，再停已离开的任务；留下的币不断流。
        self.observed_symbols = targets
        for symbol in target_set:
            self.series.setdefault(symbol, SymbolBook(symbol=symbol))
        stale_batch = self.depth_tasks.pop("batch", None)
        if stale_batch is not None:
            stale_batch.cancel()
            await asyncio.gather(stale_batch, return_exceptions=True)
        for symbol in removed:
            await self._stop_depth_task(symbol)
            self._last_background_process_ts_s.pop(symbol, None)
            self._queue_unsubscribe(symbol)
        if exchange is not None and self.enabled:
            self.depth_subscription_mode = "incremental"
            for symbol in targets:
                existing = self.depth_tasks.get(symbol)
                if existing is not None and not existing.done():
                    continue
                self.depth_tasks[symbol] = asyncio.create_task(
                    self._watch_depth(exchange, symbol),
                    name=f"wall_depth_{symbol}",
                )
        elif not self.enabled:
            self.depth_subscription_mode = "none"
            for symbol in list(self.depth_tasks):
                await self._stop_depth_task(symbol)
                self._queue_unsubscribe(symbol)
        removed_set = set(removed)
        for capture_id, capture in list(self.raw_captures.items()):
            if capture.symbol in removed_set:
                self._queue_raw_block(capture, "post_partial", capture.frames)
                self.raw_captures.pop(capture_id, None)
        for symbol in promoted:
            if symbol in target_set:
                self.start_raw_capture(symbol, "crash_promotion", post_s=300.0)
        self._last_crash_symbols = crash_now
        await self._drain_unsubscribes(exchange, max(5, len(removed)))
        keep = set(targets)
        now_s = time.time()
        for symbol, item in list(self.series.items()):
            if symbol in keep:
                continue
            if item.pending_opposite or now_s - item.last_book_ts_s < LIVE_TTL_S:
                continue
            self.series.pop(symbol, None)

    async def _run_retention(self) -> None:
        if self.store is None:
            return
        now = time.time()
        try:
            delete_blocks = getattr(self.store, "delete_old_wall_blocks", None)
            if callable(delete_blocks):
                deleted = await asyncio.to_thread(
                    delete_blocks,
                    now - EVENT_BLOCK_RETENTION_S,
                    now - BAR_RETENTION_S,
                    now - RAW_WINDOW_RETENTION_S,
                )
                self.retention_deleted += sum(int(v or 0) for v in (deleted or {}).values())
            delete_legacy = getattr(self.store, "delete_old_wall_events", None)
            if callable(delete_legacy):
                # 旧逐行表已停止增长；每分钟清 5 万，直到 24h 旧尾消失。
                removed = await asyncio.to_thread(delete_legacy, now - EVENT_RETENTION_S, 50_000)
                self.retention_deleted += int(removed or 0)
        except Exception as exc:
            self.last_error = f"retention:{exc}"

    async def run(self, exchange) -> None:
        self.running = True
        self.transport_role = str(
            getattr(exchange, "yc_transport_role", "unknown") or "unknown"
        )
        log.info("墙事件账本旁路启动（急跌∪预热前%d，不参与交易）", self.warmup_top)
        was_enabled = self.enabled
        try:
            while True:
                now_s = time.time()
                if was_enabled and not self.enabled:
                    log.info("挂单墙采集已停止（RESEARCH_WALL_LEDGER_ENABLED / 研究总开关）")
                    await self._reconcile(exchange)
                    await self.flush(force=True)
                elif (not was_enabled) and self.enabled:
                    log.info("挂单墙采集已恢复")
                was_enabled = self.enabled
                await self._reconcile(exchange)
                if self.enabled:
                    self._drain_raw_capture_requests()
                    self._drain_engine_tape()
                    for item in list(self.series.values()):
                        self._resolve_opposite(item, now_s)
                    if self.event_pending or self.bar_pending or self.raw_block_pending:
                        await self.flush()
                    if now_s - self.last_retention_ts_s >= 60:
                        await self._run_retention()
                        self.last_retention_ts_s = now_s
                try:
                    await asyncio.wait_for(
                        self._reconcile_event.wait(), timeout=1 if self.enabled else 5
                    )
                except asyncio.TimeoutError:
                    pass
                finally:
                    self._reconcile_event.clear()
        except asyncio.CancelledError:
            raise
        finally:
            await abandon_cancelled_tasks(list(self.depth_tasks.values()))
            self.depth_tasks.clear()
            for capture_id, capture in list(self.raw_captures.items()):
                self._queue_raw_block(capture, "post_partial", capture.frames)
                self.raw_captures.pop(capture_id, None)
            for symbol in list(self.observed_symbols):
                self._queue_unsubscribe(symbol)
            self.observed_symbols = []
            while self.unsubscribe_pending:
                await self._drain_unsubscribes(exchange, 5)
                if self.unsubscribe_pending:
                    await asyncio.sleep(0.2)
            try:
                await self.flush(force=True)
            except Exception:
                pass
            self.running = False


async def wall_ledger_research_loop(exchange, state, cfg) -> None:
    observer = getattr(state, "wall_ledger_observer", None)
    if observer is None:
        observer = WallLedgerObserver(state, cfg, getattr(state, "research_store", None))
        state.wall_ledger_observer = observer
    await observer.run(exchange)
