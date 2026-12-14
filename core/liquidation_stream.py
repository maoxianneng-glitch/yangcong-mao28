"""全市场强平流（Binance !forceOrder@arr）。只记账，不参与开平仓。

为什么非接不可：现有的 `liquidation_imbalance` 是拿跌深/量能/OI 推断出来的
标签，不是真强平。推断分不开「强平砸盘」和「普通止损」，而这两件事对抄底的
含义完全相反——前者是被动的、有尽头的抛压，后者可能是趋势刚开始。这条流是
唯一能把它们分开的数据源，而且不可回溯：现在不接，这段时间的强平永远拿不回来。

方向语义（极易搞反，实现和分析都以这里为准）：
    Binance 的 S 字段是**强平单自身的方向**，不是被爆仓者的持仓方向。
      S=SELL → 多头被强制卖出平仓 → 砸盘   → 记进 long_liq（forced_sell）
      S=BUY  → 空头被强制买入平仓 → 逼空   → 记进 short_liq（forced_buy）
    抄底关心的是 long_liq：多头爆仓潮往往对应恐慌低点。

名义额为什么自己算：ccxt 4.5.x 对 binanceusdm 的强平结构里 amount / quoteValue /
baseValue 全是 None，只有 price 可用。真正的量在原始 info 里（z=累计成交量，
ap=均价），所以名义额一律 z*ap 自己算，算不出就丢掉该条，不猜。
"""
from __future__ import annotations

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Optional

from services.logger import get_logger

log = get_logger("liq_stream")

# 与 microstructure 的窗口对齐，便于两套口径交叉验证
LIQ_WINDOWS: tuple[tuple[int, str], ...] = ((5, "5s"), (60, "60s"), (300, "300s"))
_MAX_WINDOW_S = max(secs for secs, _ in LIQ_WINDOWS)
# 每币最多留 300 个秒桶（=最大窗口），强平稀疏，实际远用不满
_BUCKET_MAXLEN = _MAX_WINDOW_S
# 超过这个时长没有强平的币直接从内存里摘掉，避免全市场 dict 无限长
_SYMBOL_IDLE_TTL_S = 900.0
# 断流多久算数据不可信：静默既可能是真没强平，也可能是掉线，必须分得开
_STALE_AFTER_S = 120.0


@dataclass
class _LiqBucket:
    """一秒一桶。long/short 分开存，因为两者含义相反，合并即失真。"""
    start_ts_s: int
    long_notional: float = 0.0     # 多头被强平（S=SELL，砸盘）
    short_notional: float = 0.0    # 空头被强平（S=BUY，逼空）
    long_count: int = 0
    short_count: int = 0
    long_max: float = 0.0
    short_max: float = 0.0


@dataclass
class LiquidationState:
    """模块内存态。不进 AppState 的交易字段，纯旁路。"""
    buckets: dict[str, deque] = field(default_factory=dict)
    last_event_ts_s: dict[str, float] = field(default_factory=dict)
    connected: bool = False
    stream_started_ts_s: float = 0.0
    last_message_ts_s: float = 0.0
    total_events: int = 0
    dropped_events: int = 0
    gap_count: int = 0


def parse_liquidation(item: dict) -> Optional[dict]:
    """把 ccxt 的强平结构解析成 {symbol, side, notional, ts_s}。

    解析不出量或价就返回 None——宁可少一条样本，也不要拿猜的名义额污染统计。
    """
    if not isinstance(item, dict):
        return None
    info = item.get("info")
    info = info if isinstance(info, dict) else {}

    def _f(v) -> Optional[float]:
        try:
            if v is None or v == "":
                return None
            return float(v)
        except (TypeError, ValueError):
            return None

    # z=累计成交量优先，回退 l=末次成交量，再回退 q=委托量
    qty = _f(info.get("z")) or _f(info.get("l")) or _f(info.get("q"))
    # ap=均价优先，回退 p=委托价，再回退 ccxt 解析出的 price
    px = _f(info.get("ap")) or _f(info.get("p")) or _f(item.get("price"))
    if not qty or not px or qty <= 0 or px <= 0:
        return None

    raw_side = str(info.get("S") or item.get("side") or "").upper()
    if raw_side not in ("BUY", "SELL"):
        return None

    ts_ms = _f(info.get("T")) or _f(item.get("timestamp"))
    ts_s = (ts_ms / 1000.0) if ts_ms else time.time()

    symbol = str(item.get("symbol") or "")
    if not symbol:
        return None

    return {
        "symbol": symbol,
        # 语义见模块头：SELL=多头被平=砸盘
        "direction": "long_liq" if raw_side == "SELL" else "short_liq",
        "notional": qty * px,
        "ts_s": ts_s,
    }


def ingest(st: LiquidationState, event: dict) -> None:
    """把一条解析好的强平写进秒桶。O(1)，不加锁（单事件循环单写者）。"""
    if not isinstance(event, dict):
        return
    symbol = event.get("symbol")
    if not symbol:
        return
    sec = int(event["ts_s"])
    dq = st.buckets.get(symbol)
    if dq is None:
        dq = deque(maxlen=_BUCKET_MAXLEN)
        st.buckets[symbol] = dq
    if not dq or sec > dq[-1].start_ts_s:
        dq.append(_LiqBucket(start_ts_s=sec))
        b = dq[-1]
    elif sec == dq[-1].start_ts_s:
        b = dq[-1]
    else:
        # 轻微乱序：能找到那一秒的桶就回填，不能就丢并计数。
        # 不在 deque 中间插桶——插入会打乱有序性，而 dropped_events 可审计。
        b = next((x for x in dq if x.start_ts_s == sec), None)
        if b is None:
            st.dropped_events += 1
            return
    n = float(event.get("notional") or 0.0)
    if event.get("direction") == "long_liq":
        b.long_notional += n
        b.long_count += 1
        b.long_max = max(b.long_max, n)
    else:
        b.short_notional += n
        b.short_count += 1
        b.short_max = max(b.short_max, n)
    st.last_event_ts_s[symbol] = event["ts_s"]
    st.total_events += 1


def window_metrics(st: LiquidationState, symbol: str,
                   now: Optional[float] = None) -> dict[str, Any]:
    """按窗口摊平成快照字段。纯读内存，无网络，开仓路径可直接调。

    没有任何强平记录时返回 0 而不是 None：这里的 0 是「确实没强平」，
    与断流区分靠 liq_stream_stale / liq_stream_connected，不靠空值。
    """
    now = float(now if now is not None else time.time())
    out: dict[str, Any] = {}
    dq = st.buckets.get(symbol) or ()
    for secs, name in LIQ_WINDOWS:
        cutoff = int(now) - secs + 1
        rows = [b for b in dq if b.start_ts_s >= cutoff]
        long_n = sum(b.long_notional for b in rows)
        short_n = sum(b.short_notional for b in rows)
        out[f"liq_long_notional_{name}_usdt"] = long_n
        out[f"liq_short_notional_{name}_usdt"] = short_n
        out[f"liq_long_count_{name}"] = sum(b.long_count for b in rows)
        out[f"liq_short_count_{name}"] = sum(b.short_count for b in rows)
        out[f"liq_long_max_{name}_usdt"] = max((b.long_max for b in rows), default=0.0)
        out[f"liq_net_notional_{name}_usdt"] = long_n - short_n
        total = long_n + short_n
        # 多头爆仓占比：抄底关心的是「这波抛压里有多少是被动强平」
        out[f"liq_long_share_{name}"] = (long_n / total) if total > 0 else None
    last = st.last_event_ts_s.get(symbol)
    out["liq_last_event_age_s"] = (now - last) if last else None
    out["liq_stream_connected"] = int(bool(st.connected))
    out["liq_stream_age_s"] = (
        now - st.last_message_ts_s if st.last_message_ts_s else None
    )
    out["liq_stream_stale"] = int(
        (not st.connected)
        or (not st.last_message_ts_s)
        or (now - st.last_message_ts_s > _STALE_AFTER_S)
    )
    # 订阅时长不足一个窗口时，窗口内的 0 不代表真没强平
    started = st.stream_started_ts_s
    out["liq_stream_uptime_s"] = (now - started) if started else None
    return out


def prune(st: LiquidationState, now: Optional[float] = None) -> int:
    """摘掉长期无强平的币。全市场几百币，不清会一直涨。"""
    now = float(now if now is not None else time.time())
    dead = [s for s, ts in st.last_event_ts_s.items()
            if now - ts > _SYMBOL_IDLE_TTL_S]
    for s in dead:
        st.buckets.pop(s, None)
        st.last_event_ts_s.pop(s, None)
    return len(dead)


async def liquidation_stream_loop(exchange, state, cfg=None) -> None:
    """全市场强平流后台环。

    完全独立于开仓路径：这里只往内存秒桶写，开仓侧只读。任何异常都退避重连，
    不向上抛，也不碰任何交易状态。
    """
    st = LiquidationState()
    # 挂到 state 供快照读取；用独立属性名，不与推断标签 liquidation_imbalance 混淆
    try:
        state.liquidation_stream = st
    except Exception:
        pass

    retry = 0
    last_prune = 0.0
    log.info("强平流启动（!forceOrder@arr，只记账不进开平仓门）")
    while True:
        try:
            # 传 None 而不是 []：ccxt 4.5.x 对空列表会在 get_market_from_symbols
            # 里崩掉，None 才走全市场分支
            items = await exchange.watch_liquidations_for_symbols(None)
            if not st.stream_started_ts_s:
                st.stream_started_ts_s = time.time()
            st.connected = True
            st.last_message_ts_s = time.time()
            retry = 0
            for item in (items or []):
                try:
                    ev = parse_liquidation(item)
                    if ev is None:
                        st.dropped_events += 1
                        continue
                    ingest(st, ev)
                except Exception as exc:
                    st.dropped_events += 1
                    log.debug(f"强平事件解析失败(忽略): {exc}")

            now = time.time()
            if now - last_prune > 300.0:
                last_prune = now
                prune(st, now)
        except asyncio.CancelledError:
            st.connected = False
            break
        except Exception as exc:
            st.connected = False
            st.gap_count += 1
            retry += 1
            delay = min(2 ** retry, 60)
            log.debug(f"强平流断开(第{retry}次，{delay}s 后重连): {exc}")
            await asyncio.sleep(delay)
