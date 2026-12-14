"""
持仓量 OI（Open Interest）轮询与研究快照。

数据源：币安 fetchOpenInterestHistory（5m 粒度，**轮询**即可，非逐笔流）。
低频、并发受限：拉取失败不写脏数据。数据保留在 state.oi_data；本模块不提供评分入口。
"""
from __future__ import annotations

import asyncio
import time

from core.config import Config
from core.state import AppState
from services.logger import get_logger

log = get_logger("oi")

_MAX_CONCURRENCY = 5
# 5 分钟 bar：3 小时回看需要 36 个间隔，多取一根用于定位起点。
# 只是把每次响应从 4 行放大到 37 行，REST 调用次数不变。
_OI_RESEARCH_LOOKBACK_S = 3 * 3600
_OI_HISTORY_BARS = 37


def _oi_value(entry: dict) -> float:
    """从 ccxt OI 记录里取一个可比的数值。

    **必须优先用合约张数（openInterestAmount），不能用名义价值（openInterestValue）**：
    名义价值 ≈ 合约张数 × 价格，抄底场景价格本身在跌，就算张数完全不变，
    名义价值也会显示"下降"，被误判成"去杠杆出清"而错误加分。张数才是真正反映
    杠杆结构变化的量。仅当交易所不提供张数字段时才退回价值（并在上层标注口径）。
    """
    info = entry.get("info") or {}
    for k in ("sumOpenInterest", "openInterest"):
        v = info.get(k)
        if v:
            try:
                return float(v)
            except (TypeError, ValueError):
                continue
    v = entry.get("openInterestAmount")
    if v:
        try:
            return float(v)
        except (TypeError, ValueError):
            pass
    # 退回名义价值（口径较差，但总比没有强；数量级差异不影响 delta% 计算的方向性）
    for k in ("openInterestValue",):
        v = entry.get(k)
        if v:
            try:
                return float(v)
            except (TypeError, ValueError):
                continue
    v = (info or {}).get("sumOpenInterestValue")
    if v:
        try:
            return float(v)
        except (TypeError, ValueError):
            pass
    return 0.0



def _oi_change_over(
    vals: list[tuple[float, float]], lookback_s: float,
) -> float | None:
    """按时间戳回看 lookback_s 的 OI 变化率；样本不够整窗就返回 None。

    取「最后一根不晚于目标时刻的 bar」，与标定脚本 oi_change_at 同法，
    这样研究对照才是同口径。不足整窗时绝不拿最旧一根顶上——短窗冒充长窗
    正是 d15m 当 3h 用的那类口径污染。
    """
    if len(vals) < 2:
        return None
    now_ms = vals[-1][1] or 0
    if not now_ms:
        return None
    target_ms = now_ms - lookback_s * 1000.0
    base = None
    for value, ts in vals:
        if ts and ts <= target_ms:
            base = value
    if not base or base <= 0:
        return None
    return (vals[-1][0] - base) / base


async def _fetch_one(exchange, sym: str, cfg: Config, sem: asyncio.Semaphore,
                     state: AppState) -> None:
    async with sem:
        try:
            fn = getattr(exchange, "fetch_open_interest_history", None)
            if fn is None:
                return
            hist = await fn(sym, "5m", None, _OI_HISTORY_BARS)
            vals = [(_oi_value(h), h.get("timestamp", 0)) for h in (hist or [])]
            vals = [(v, t) for v, t in vals if v > 0]
            if len(vals) < 2:
                return
            oi_now = vals[-1][0]
            oi_5m = vals[-2][0] if len(vals) >= 2 else oi_now
            oi_15m = vals[-4][0] if len(vals) >= 4 else vals[0][0]
            d5m = (oi_now - oi_5m) / oi_5m if oi_5m > 0 else 0.0
            d15m = (oi_now - oi_15m) / oi_15m if oi_15m > 0 else 0.0
            state.oi_data[sym] = {
                "oi": oi_now, "d5m": d5m, "d15m": d15m,
                "d3h": _oi_change_over(vals, _OI_RESEARCH_LOOKBACK_S),
                "ts": time.time(),
            }
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.debug(f"[{sym}] OI 拉取失败(忽略): {e}")


async def oi_loop(exchange, state: AppState, cfg: Config, notify_fn=None) -> None:
    """周期性轮询 watchlist 的持仓量，写 state.oi_data。fail-open、并发受限。"""
    log.info("OI 持仓量模块启动")
    while True:
        try:
            if not cfg.oi_enabled:
                await asyncio.sleep(cfg.oi_poll_sec)
                continue
            symbols = list(state.watchlist)
            if symbols:
                sem = asyncio.Semaphore(_MAX_CONCURRENCY)
                await asyncio.gather(
                    *(_fetch_one(exchange, s, cfg, sem, state) for s in symbols),
                    return_exceptions=True,
                )
                # 清理已出监控列表的 symbol，避免 oi_data 无限增长
                watch = set(symbols)
                for s in [k for k in state.oi_data if k not in watch]:
                    state.oi_data.pop(s, None)
            await asyncio.sleep(cfg.oi_poll_sec)
        except asyncio.CancelledError:
            break
        except Exception as e:
            log.warning(f"OI 模块异常: {e}")
            await asyncio.sleep(cfg.oi_poll_sec)
