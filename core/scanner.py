"""
模块一：雷达扫描 (Scanner) — R45 版
职责：冷启动拉取全场历史日线，评分筛选出处于历史/季度/月度新低的优质标的
运行节奏：冷启动全量（约 2-3 分钟）→ 按 cfg.scan_interval 增量更新（默认 3 分钟）
R45 新增：为 CoinHistory 计算 low_7d（7日最低价）和 ma20（20日均线）
"""
from __future__ import annotations
import asyncio
import json
import os
import statistics
import time
from collections import deque
from typing import TYPE_CHECKING

from core.config import Config
from core.delist_guard import DelistGuard
from core.http_transport import fetch_tickers_shared
from core.models import CoinHistory, EngineStatus, NewLowLevel
from core.pool_observation import build_pool_effective_config
from core.research import (
    config_hash as research_config_hash, new_candidate_id, new_discovery_id,
)
from core.state import AppState
from services.logger import get_logger

if TYPE_CHECKING:
    import ccxtpro as ccxt

log = get_logger("scanner")


# ─────────────────────────────────────────────────────────────────────────────
# 工具函数
# ─────────────────────────────────────────────────────────────────────────────

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CACHE_DIR  = os.path.join(_PROJECT_ROOT, "cache")
CACHE_FILE = os.path.join(CACHE_DIR, "ohlcv_cache.json")
CACHE_MAX_AGE = 24 * 3600  # 超过 24h 全量刷新

_UNIVERSE_EXACT_BLACKLIST = {
    "BTCDOM", "USDC", "FDUSD", "TUSD", "USDP", "BUSD", "USDS", "USDE",
}

# 稳定币与贵金属代币再做一层基础币兜底；即使交易所元数据缺字段也不会入池。
_STABLECOIN_BASES = {
    "USDT", "USDC", "TUSD", "FDUSD", "USTC", "DAI", "BUSD", "USDP",
    "GUSD", "FRAX", "LUSD", "PYUSD", "USDD", "USDS", "USDE", "EURC",
    "EURT", "RLUSD", "USD1",
}
_NON_CRYPTO_BASES = {"PAXG", "XAUT"}


# 交易所元数据识别出的"非加密标的"(金属/股票/指数 TradFi 永续)，冷启动 load_markets 时填充。
# 用 contractType / underlyingType 程序化判定，自动覆盖币安现在及将来上的所有 xStocks/商品永续，
# 无需手工维护基础币黑名单。
_NON_CRYPTO_SYMBOLS: set[str] = set()


def _is_crypto_perp(m: dict) -> bool:
    """判断某市场是否为加密货币永续（排除金属/股票/指数等 TradFi 永续）。

    无元数据时返回 False（宁可漏纳，也不让未知 TradFi 进池）。
    """
    if not m:
        return False
    info = m.get("info") or {}
    ctype = str(info.get("contractType") or "").upper()
    if ctype and ctype != "PERPETUAL":
        # TRADIFI_PERPETUAL 等一律视为非加密
        return False
    utype = str(info.get("underlyingType") or "").upper()
    if utype in ("EQUITY", "COMMODITY", "INDEX", "FOREX", "BOND"):
        return False
    return True


def _refresh_non_crypto_symbols(markets: dict) -> None:
    """从 load_markets 结果刷新非加密标的集合。"""
    found = {
        s for s, m in markets.items()
        if isinstance(m, dict) and ":USDT" in s and not _is_crypto_perp(m)
    }
    if found:
        _NON_CRYPTO_SYMBOLS.update(found)
        log.info(f"识别非加密标的(金属/股票/指数)共 {len(found)} 个，已排除："
                 f"{', '.join(sorted(s.split('/')[0] for s in found)[:20])}"
                 + (" …" if len(found) > 20 else ""))


def _configured_excluded_bases(cfg: Config | None) -> set[str]:
    raw = getattr(cfg, "radar_exclude_bases", "") if cfg is not None else ""
    return {part.strip().upper() for part in str(raw).split(",") if part.strip()}


def _is_target_universe_symbol(symbol: str, cfg: Config | None = None) -> bool:
    if symbol in _NON_CRYPTO_SYMBOLS:
        return False
    base = symbol.split("/")[0].upper()
    if base in _UNIVERSE_EXACT_BLACKLIST:
        return False
    if base in _STABLECOIN_BASES or base in _NON_CRYPTO_BASES:
        return False
    return base not in _configured_excluded_bases(cfg)


def _save_cache(ohlcv_map: dict[str, list]) -> None:
    """将 OHLCV 数据写入本地 JSON 缓存"""
    os.makedirs(CACHE_DIR, exist_ok=True)
    payload = {
        "ts": time.time(),
        "data": {sym: klines for sym, klines in ohlcv_map.items() if klines},
    }
    tmp = CACHE_FILE + ".tmp"
    with open(tmp, "w") as f:
        json.dump(payload, f)
    os.replace(tmp, CACHE_FILE)
    log.info(f"OHLCV 缓存已保存 → {len(payload['data'])} 个币种")


def _load_cache() -> tuple[dict[str, list], float]:
    """
    读取本地缓存，返回 (ohlcv_map, cache_timestamp)
    缓存不存在或损坏则返回空 dict
    """
    if not os.path.exists(CACHE_FILE):
        return {}, 0.0
    try:
        with open(CACHE_FILE) as f:
            payload = json.load(f)
        ts = payload.get("ts", 0.0)
        data = payload.get("data", {})
        log.info(f"读取缓存成功 | {len(data)} 个币种 | 缓存时间: {time.strftime('%m-%d %H:%M', time.localtime(ts))}")
        return data, ts
    except Exception as e:
        log.warning(f"缓存读取失败: {e}，将全量拉取")
        return {}, 0.0


async def _fetch_incremental_daily(exchange, symbol: str, cached_klines: list,
                                    sem: asyncio.Semaphore) -> list:
    """基于缓存增量拉取：只拉缓存最后一根 K 线之后的数据"""
    async with sem:
        if not cached_klines:
            return await _fetch_full_daily(exchange, symbol)
        last_ts = cached_klines[-1][0]
        try:
            new_batch = await exchange.fetch_ohlcv(symbol, "1d", since=last_ts, limit=500)
        except Exception as e:
            log.debug(f"增量拉取 {symbol} 失败: {e}")
            return cached_klines
        if not new_batch:
            return cached_klines
        if new_batch[0][0] == last_ts:
            cached_klines[-1] = new_batch[0]
            new_batch = new_batch[1:]
        cached_klines.extend(new_batch)
        return cached_klines


async def _fetch_full_daily(exchange, symbol: str) -> list:
    """全量拉取（无 Semaphore 版，由调用方控制）"""
    all_data, since = [], None
    while True:
        try:
            batch = await exchange.fetch_ohlcv(symbol, "1d", since=since, limit=500)
        except Exception as e:
            log.warning(f"拉取 {symbol} 日线失败: {e}")
            return all_data
        if not batch:
            break
        all_data.extend(batch)
        if len(batch) < 500:
            break
        since = batch[-1][0] + 1
        await asyncio.sleep(0.05)
    return all_data


def _calc_score(coin: CoinHistory, cfg: Config) -> tuple[float, NewLowLevel]:
    """
    R45 预筛评分：新低级别 + 24h跌幅 + 资金费率 + MA20惩罚
    返回 (score, level)
    """
    closes  = [c[4] for c in coin.ohlcv]
    current = closes[-1]

    # ── 维度一：距历史低位的接近程度 ──────────────────────────────
    if current <= coin.atl * (1 + cfg.atl_threshold):
        level, base = NewLowLevel.ATL, 35
    elif current <= coin.low_90d * (1 + cfg.low90d_threshold):
        level, base = NewLowLevel.LOW90, 25
    elif current <= coin.low_30d * (1 + cfg.low30d_threshold):
        level, base = NewLowLevel.LOW30, 15
    elif coin.pct_change_24h <= -cfg.drop24h_entry_min:
        level, base = NewLowLevel.DROP24H, 10
    else:
        return 0.0, NewLowLevel.NONE

    score = float(base)

    # ── 维度二：24h跌幅深度（宽于引擎门槛，只用于排序）──────────────
    drop_24h = coin.pct_change_24h
    if drop_24h <= -0.20:
        score += 12
    elif drop_24h <= -0.15:
        score += 10
    elif drop_24h <= -0.10:
        score += 7
    elif drop_24h <= -0.08:
        score += 5
    elif drop_24h <= -0.05:
        score += 3

    # ── 维度三：资金费率（负费率 = 空头拥挤 = 轧空潜力）────────────
    fr = coin.funding_rate
    if fr < -0.0005:
        score += 15
    elif fr < -0.0001:
        score += 5

    # ── 维度四：MA20 趋势惩罚（与 R45 V4 保持方向一致）───────────
    if coin.ma20 > 0:
        ma20_dist = (coin.ma20 - current) / coin.ma20
        if ma20_dist > 0.30:
            score -= cfg.ma20_penalty

    return max(score, 0.0), level


_EXIT_HYSTERESIS = 0.6  # 退出阈值 = 入场阈值 × 0.6（防止边界抖动）
_WARMUP_RANGE_MIN_BARS = 90
_WARMUP_RANGE_RETENTION_BUFFER = 0.10
_WARMUP_FLOOR_LIFT_MIN = 0.20

def _passes_hard_filter(coin: CoinHistory, cfg: Config,
                        in_watchlist: bool = False) -> tuple[bool, str]:
    """
    一票否决过滤器：只保留最基本的硬规则，让 R45 引擎自己决定信号质量
    返回 (通过, 拒绝原因)

    in_watchlist=True 时使用更宽松的退出阈值，防止边界币反复进出监控池
    """
    total_days = len(coin.ohlcv)

    # ① 稳定币 / 贵金属 / 股票指数(TradFi) 过滤
    base = coin.symbol.replace("/USDT:USDT", "")
    if coin.symbol in _NON_CRYPTO_SYMBOLS:
        return False, f"非加密标的(金属/股票/指数:{base})"
    if base in _STABLECOIN_BASES:
        return False, f"稳定币({base})"
    if base in _NON_CRYPTO_BASES:
        return False, f"非加密货币标的({base})"
    if base in _configured_excluded_bases(cfg):
        return False, f"雷达排除名单({base})"

    # ② 上市天数（日线根数；热调 MIN_LISTING_DAYS，默认 45）
    if total_days < cfg.min_listing_days:
        return False, f"上市仅 {total_days} 天"

    # ③ 24h 流动性（已在监控池的币用更宽松的阈值）
    vol_threshold = cfg.min_volume_24h * (_EXIT_HYSTERESIS if in_watchlist else 1.0)
    if coin.vol_24h_usdt < vol_threshold:
        return False, f"24h 成交额 {coin.vol_24h_usdt/1e6:.1f}M < {vol_threshold/1e6:.0f}M"

    # ④ 当日恐慌强度（已在监控池的币用更宽松的退出阈值，防抖动）
    drop_threshold = cfg.drop24h_entry_min * (_EXIT_HYSTERESIS if in_watchlist else 1.0)
    if coin.pct_change_24h > -drop_threshold:
        return False, f"24h 跌幅 {coin.pct_change_24h*100:.1f}% < {drop_threshold*100:.0f}%"

    # ⑤ 跌幅封顶 — R52a: 跌太深的币不接盘
    # Bug-1 修复：已在监控池的币 DROP_CAP 放宽（与 vol/drop24h 的 hysteresis 对称）
    # 已进池 = 已通过 delist_guard 公告黑名单 + 年龄/成交额硬过滤，闪崩超过入场 cap 时不应自踢
    cap_threshold = cfg.drop_cap / _EXIT_HYSTERESIS if in_watchlist else cfg.drop_cap
    if cap_threshold < 1.0 and coin.pct_change_24h < -cap_threshold:
        return False, f"24h 跌幅 {coin.pct_change_24h*100:.1f}% 超过封顶 {cap_threshold*100:.0f}%"

    # ⑥ 距 7 日新低距离（与 engine 左脚过滤对齐的预过滤，省 WS/CPU）
    # engine 入场门槛：low_7d × (1 + 5%)；scanner 放宽至 3× = 15% 容差
    # 作用：离 7 日新低太远的币根本触发不了引擎左脚，不该维持 WS 流浪费资源
    # 已入池再放宽至 25%（5% × 3 / 0.6），防止边界币反复进出
    if cfg.daily_new_low_filter and coin.low_7d > 0:
        scanner_tol = cfg.daily_new_low_tolerance * 3.0
        if in_watchlist:
            scanner_tol /= _EXIT_HYSTERESIS
        threshold_price = coin.low_7d * (1.0 + scanner_tol)
        current = coin.ohlcv[-1][4] if coin.ohlcv else 0.0
        if current > 0 and current > threshold_price:
            gap_pct = (current / coin.low_7d - 1.0) * 100
            return False, (
                f"距7日新低 {gap_pct:.0f}% > {scanner_tol*100:.0f}% "
                f"(low_7d={coin.low_7d:.4f}, 现价={current:.4f})"
            )

    return True, ""


# ── 双池：容量以 cfg.warmup_size / cfg.crash_size 为准（现网 80 + 20）──────
# 预热：不要求已跌 5%，提前开 WS 攒成交；急跌：短窗跌速命中后强制观察。
_PRICE_RING: dict[str, deque] = {}
_PRICE_RING_MAX = 360  # ~3min if ~2 updates/sec; miniTicker 通常更稀疏


def _passes_base_universe(coin: CoinHistory, cfg: Config,
                          in_watchlist: bool = False) -> tuple[bool, str]:
    """宇宙排雷 + 流动性 + 上市天数（不含 24h 跌幅硬门）。"""
    total_days = len(coin.ohlcv)
    base = coin.symbol.replace("/USDT:USDT", "")
    if coin.symbol in _NON_CRYPTO_SYMBOLS:
        return False, f"非加密标的(金属/股票/指数:{base})"
    if base in _STABLECOIN_BASES:
        return False, f"稳定币({base})"
    if base in _NON_CRYPTO_BASES:
        return False, f"非加密货币标的({base})"
    if base in _configured_excluded_bases(cfg):
        return False, f"雷达排除名单({base})"
    if total_days < cfg.min_listing_days:
        return False, f"上市仅 {total_days} 天"
    vol_threshold = cfg.min_volume_24h * (_EXIT_HYSTERESIS if in_watchlist else 1.0)
    if coin.vol_24h_usdt < vol_threshold:
        return False, f"24h 成交额 {coin.vol_24h_usdt/1e6:.1f}M < {vol_threshold/1e6:.0f}M"
    return True, ""


def _passes_warmup_filter(coin: CoinHistory, cfg: Config,
                          in_watchlist: bool = False) -> tuple[bool, str]:
    """预热硬门：默认可不要求大跌；若 WARMUP_DROP24H_MIN>0 则加 24h 跌幅弱门。

    弱门用滞回（已在池 ×0.6）防边界抖；阈值应 ≤ DROP24H_ENTRY_MIN，避免比认脚还严。
    WARMUP_MAX_24H_GAIN>0 时拒绝 24h 涨幅过大的币；已在池把上限放宽，防边界抖。
    """
    ok, reason = _passes_base_universe(coin, cfg, in_watchlist=in_watchlist)
    if not ok:
        return ok, reason
    soft_drop = float(getattr(cfg, "warmup_drop24h_min", 0) or 0)
    if soft_drop > 0:
        drop_threshold = soft_drop * (_EXIT_HYSTERESIS if in_watchlist else 1.0)
        if coin.pct_change_24h > -drop_threshold:
            return False, (
                f"预热24h跌幅 {coin.pct_change_24h*100:.1f}% "
                f"< 弱门 {drop_threshold*100:.1f}%"
            )
    max_gain = float(getattr(cfg, "warmup_max_24h_gain", 0) or 0)
    if max_gain > 0:
        gain_cap = max_gain / _EXIT_HYSTERESIS if in_watchlist else max_gain
        if coin.pct_change_24h > gain_cap:
            return False, (
                f"预热24h涨幅 {coin.pct_change_24h*100:.1f}% "
                f"> 上限 {gain_cap*100:.1f}%"
            )
    current = float(coin.ohlcv[-1][4]) if coin.ohlcv else 0.0
    if cfg.daily_new_low_filter and coin.low_7d > 0:
        # 预热用 5× 容差（默认约 25%）；已在池再放宽
        scanner_tol = cfg.daily_new_low_tolerance * 5.0
        if in_watchlist:
            scanner_tol /= _EXIT_HYSTERESIS
        threshold_price = coin.low_7d * (1.0 + scanner_tol)
        if current > 0 and current > threshold_price:
            gap_pct = (current / coin.low_7d - 1.0) * 100
            return False, (
                f"预热距7日新低 {gap_pct:.0f}% > {scanner_tol*100:.0f}% "
                f"(low_7d={coin.low_7d:.4f}, 现价={current:.4f})"
            )
    ok, reason = _passes_low_7d_elevation_filter(coin, current, cfg)
    if not ok:
        return False, f"预热{reason}"
    cap = float(getattr(cfg, "warmup_max_90d_range_pos", 0) or 0)
    if cap > 0 and current > 0 and len(coin.ohlcv) >= _WARMUP_RANGE_MIN_BARS:
        low_90 = float(getattr(coin, "low_90d", 0) or 0)
        high_90 = float(getattr(coin, "high_90d", 0) or 0)
        low_30 = float(getattr(coin, "low_30d", 0) or 0)
        span = high_90 - low_90
        if span > 0 and low_90 > 0 and low_30 > 0:
            pos = (current - low_90) / span
            floor_lift = low_30 / low_90 - 1.0
            effective_cap = min(
                1.0,
                cap + (_WARMUP_RANGE_RETENTION_BUFFER if in_watchlist else 0.0),
            )
            if pos > effective_cap and floor_lift > _WARMUP_FLOOR_LIFT_MIN:
                return False, (
                    f"预热高位横盘：90日区间位置 {pos*100:.0f}% "
                    f"> {effective_cap*100:.0f}%, 30日地板抬升 "
                    f"{floor_lift*100:.0f}% > {_WARMUP_FLOOR_LIFT_MIN*100:.0f}% "
                    f"(高位 {high_90:.4f} / 低位 {low_90:.4f})"
                )
    return True, ""


def _calc_warmup_score(coin: CoinHistory, cfg: Config) -> float:
    """预热分：低位/转弱为主，波动与流动性为辅，费率少量加分。"""
    if not coin.ohlcv:
        return 0.0
    current = float(coin.ohlcv[-1][4])
    if current <= 0:
        return 0.0
    score = 0.0
    # 低位接近度（7日 / 90日）
    if coin.low_7d > 0:
        gap7 = max(0.0, current / coin.low_7d - 1.0)
        score += max(0.0, 35.0 * (1.0 - gap7 / max(cfg.daily_new_low_tolerance * 5.0, 1e-6)))
    if coin.low_90d > 0:
        gap90 = max(0.0, current / coin.low_90d - 1.0)
        score += max(0.0, 20.0 * (1.0 - gap90 / 0.30))
    # 转弱：24h 跌有助分，但不要求硬门槛
    d24 = coin.pct_change_24h
    if d24 <= -0.08:
        score += 15.0
    elif d24 <= -0.03:
        score += 10.0
    elif d24 <= 0:
        score += 5.0
    # 波动放大（90日振幅）
    if coin.high_90d > coin.low_90d > 0:
        rng = (coin.high_90d - coin.low_90d) / current
        score += min(15.0, rng * 40.0)
    # 流动性
    if coin.vol_24h_usdt >= cfg.min_volume_24h:
        score += min(10.0, 10.0 * (coin.vol_24h_usdt / (cfg.min_volume_24h * 10)))
    # 负费率辅助
    fr = coin.funding_rate
    if fr < -0.0005:
        score += 5.0
    elif fr < -0.0001:
        score += 2.0
    return score


def _gap_from_low_7d(coin: CoinHistory, price: float) -> float | None:
    """现价相对 7 日低点的涨幅比例 (0=贴低, 0.1=高出10%)。"""
    if coin.low_7d <= 0 or price <= 0:
        return None
    return max(0.0, price / coin.low_7d - 1.0)


def _low_7d_elevated(coin: CoinHistory, cfg: Config) -> bool:
    """7 日低明显高于 90 日低 → 高位横盘刷出来的「假新低」。"""
    if not cfg.daily_new_low_filter:
        return False
    ratio_min = float(getattr(cfg, "low_7d_elevated_ratio", 0) or 0)
    if ratio_min <= 0:
        return False
    if coin.low_7d <= 0 or coin.low_90d <= 0:
        return False
    return coin.low_7d / coin.low_90d > ratio_min


def _passes_low_7d_elevation_filter(
    coin: CoinHistory, price: float, cfg: Config,
) -> tuple[bool, str]:
    """抬升惩罚：高位 7 日低时，现价还须贴近 30 日低，否则预热/急跌都不收。"""
    if not _low_7d_elevated(coin, cfg):
        return True, ""
    max_gap30 = float(
        getattr(cfg, "low_7d_elevated_near_low30_max_gap", 0) or 0
    )
    if max_gap30 <= 0:
        return True, ""
    if coin.low_30d <= 0 or price <= 0:
        return True, ""
    gap30 = price / coin.low_30d - 1.0
    if gap30 > max_gap30:
        ratio = coin.low_7d / coin.low_90d
        return False, (
            f"7日低抬升({ratio:.1f}x) 距30日低 {gap30*100:.0f}%"
            f" > {max_gap30*100:.0f}%"
            f" (low_30d={coin.low_30d:.4f}, 现价={price:.4f})"
        )
    return True, ""


def _passes_crash_low_filter(coin: CoinHistory, price: float,
                             cfg: Config) -> tuple[bool, str]:
    """急跌池低位门：距 7 日低超过上限则拒绝入池/保留。"""
    max_gap = float(getattr(cfg, "crash_low_7d_max_gap", 0) or 0)
    if max_gap <= 0:
        return True, ""
    gap = _gap_from_low_7d(coin, price)
    if gap is None:
        return True, ""
    if gap > max_gap:
        return False, (
            f"距7日低 {gap*100:.1f}% > {max_gap*100:.0f}% "
            f"(low_7d={coin.low_7d:.6f}, 现价={price:.6f})"
        )
    ok, reason = _passes_low_7d_elevation_filter(coin, price, cfg)
    if not ok:
        return False, reason
    return True, ""


def _calc_crash_score(drop_1m: float, drop_3m: float, drop_24h: float,
                      broke_low: bool, accelerating: bool) -> float:
    """急跌分：短窗速度最高，加速与破位辅助。"""
    score = 0.0
    score += min(50.0, drop_1m / 0.015 * 30.0)
    score += min(35.0, drop_3m / 0.03 * 25.0)
    if accelerating:
        score += 15.0
    if broke_low:
        score += 10.0
    if drop_24h <= -0.05:
        score += 8.0
    elif drop_24h <= -0.02:
        score += 4.0
    # 24h 大涨后的普通回撤不是本策略要找的低位恐慌，排序上主动降级。
    if drop_24h >= 0.20:
        score -= 20.0
    return max(0.0, score)


def _ring_push(symbol: str, ts: float, price: float) -> None:
    if price <= 0:
        return
    ring = _PRICE_RING.get(symbol)
    if ring is None:
        ring = deque(maxlen=_PRICE_RING_MAX)
        _PRICE_RING[symbol] = ring
    ring.append((ts, price))


def _window_drop(symbol: str, now: float, window_sec: float) -> float:
    """相对窗口内最高价的跌幅 (0~1)。"""
    ring = _PRICE_RING.get(symbol)
    if not ring:
        return 0.0
    cutoff = now - window_sec
    points = [(ts, px) for ts, px in ring if ts >= cutoff]
    if len(points) < 2:
        return 0.0
    # 数据覆盖不足时不能把十几秒的波动冒充成 1m/3m 跌幅。
    if points[-1][0] - points[0][0] < window_sec * 0.75:
        return 0.0
    peak = 0.0
    last = 0.0
    for _, px in points:
        if px > peak:
            peak = px
        last = px
    if peak <= 0 or last <= 0:
        return 0.0
    return max(0.0, (peak - last) / peak)


def _is_drop_accelerating(symbol: str, now: float) -> bool:
    """比较最近 1 分钟与此前 2 分钟的平均下跌速度。"""
    ring = _PRICE_RING.get(symbol)
    if not ring:
        return False
    points = [(ts, px) for ts, px in ring if ts >= now - 180.0]
    if len(points) < 3 or points[-1][0] - points[0][0] < 135.0:
        return False
    last_ts, last_px = points[-1]
    start_3m_ts, start_3m = points[0]
    start_1m_ts, start_1m = next(
        ((ts, px) for ts, px in points if ts >= now - 60.0),
        (0.0, 0.0),
    )
    if min(last_px, start_1m, start_3m) <= 0:
        return False
    recent_sec = last_ts - start_1m_ts
    prior_sec = start_1m_ts - start_3m_ts
    if recent_sec < 45.0 or prior_sec < 60.0:
        return False
    recent_1m = max(0.0, (start_1m - last_px) / start_1m)
    prior_2m = max(0.0, (start_3m - start_1m) / start_3m)
    recent_rate = recent_1m / recent_sec
    prior_rate = prior_2m / prior_sec
    return recent_1m >= 0.005 and recent_rate >= prior_rate * 1.25


def _engine_protected(state: AppState | None, symbol: str) -> bool:
    if not state:
        return False
    if symbol in state.positions or symbol in state.pending_open_symbols:
        return True
    es = state.engine_states.get(symbol)
    if es is None:
        return False
    if getattr(es, "status", None) not in (None, EngineStatus.IDLE):
        return True
    if getattr(es, "anchor_price", None):
        return True
    return False


def _admit_crash(state: AppState, cfg: Config, symbol: str, score: float,
                 reason: str, drop_1m: float, drop_3m: float,
                 drop_24h: float, signal_px: float) -> tuple[str, str | None]:
    """尝试写入急跌名单；返回 (added/upgraded/updated/rejected, 被替换币)。"""
    now = time.time()
    meta = state.crash_meta

    # 先清理已经到期且没有进行中形态的旧记录，避免元数据越积越多。
    for old_sym, old_meta in list(meta.items()):
        if float(old_meta.get("until", 0)) <= now and not _engine_protected(state, old_sym):
            meta.pop(old_sym, None)

    if symbol in meta:
        prev = meta[symbol]
        previous_peak = float(prev.get("peak_score", prev.get("score", 0)))
        prev["score"] = score
        if score > previous_peak:
            prev["peak_score_ts"] = now
        prev["peak_score"] = max(previous_peak, score)
        prev["reason"] = reason
        prev["drop_1m"] = drop_1m
        prev["drop_3m"] = drop_3m
        prev["drop_24h"] = drop_24h
        prev["last_hit"] = now
        prev["signal_px"] = signal_px
        # 上面这批全是「最新一次命中」，重复命中会盖掉首捕值。研究要问的
        # 「当初是多急的跌被抓住的」得靠 first_*，缺了就永远还原不回来。
        prev.setdefault("first_signal_px", signal_px)
        prev.setdefault("first_score", score)
        prev.setdefault("first_reason", reason)
        prev.setdefault("first_drop_1m", drop_1m)
        prev.setdefault("first_drop_3m", drop_3m)
        prev.setdefault("first_drop_24h", drop_24h)
        prev["hit_count"] = int(prev.get("hit_count") or 1) + 1
        # 保留时间从首次命中算，不再被每个 ticker 无限向后推。
        if score >= previous_peak + 5.0:
            return "upgraded", None
        return "updated", None

    active = [(s, m) for s, m in meta.items() if float(m.get("until", 0)) > now
              or _engine_protected(state, s)]
    payload = {
        "until": now + cfg.crash_hold_sec,
        "score": score,
        "peak_score": score,
        "reason": reason,
        "drop_1m": drop_1m,
        "drop_3m": drop_3m,
        "drop_24h": drop_24h,
        "signal_px": signal_px,
        "first_hit": now,
        "last_hit": now,
        "peak_score_ts": now,
        "hit_count": 1,
        # 首捕值单独留一份，后续重复命中只更新上面那批
        "first_signal_px": signal_px,
        "first_score": score,
        "first_reason": reason,
        "first_drop_1m": drop_1m,
        "first_drop_3m": drop_3m,
        "first_drop_24h": drop_24h,
    }
    if len(active) < cfg.crash_size:
        meta[symbol] = payload
        return "added", None

    # 受保护币不参与替换候选；不能因为最低分刚好受保护就卡死整个池。
    replaceable = [(s, m) for s, m in active if not _engine_protected(state, s)]
    if not replaceable:
        return "rejected", None
    replaceable.sort(key=lambda x: float(x[1].get("score", 0)))
    worst_sym, worst = replaceable[0]
    if score < float(worst.get("score", 0)) * cfg.crash_replace_margin:
        return "rejected", None
    meta.pop(worst_sym, None)
    meta[symbol] = payload
    return "added", worst_sym


def _record_radar_capture(state: AppState, cfg: Config, symbol: str,
                          signal_px: float, score: float, drop_1m: float,
                          drop_3m: float, drop_24h: float,
                          accelerating: bool, broke_low: bool) -> None:
    """把首次雷达捕获写进研究表，后续自动补 1m~1h 表现。"""
    store = getattr(state, "research_store", None)
    if store is None or not cfg.research_telemetry_enabled or signal_px <= 0:
        return
    try:
        capture_ts_s = time.time()
        discovery_id, discovery = _ensure_pool_discovery(
            state, symbol, "crash_pool", capture_ts_s,
            in_actual=True, in_shadow=True,
        )
        candidate_id = new_candidate_id("radar", symbol)
        actual_before = symbol in state.watchlist
        shadow_before = symbol in state.shadow_elastic_watchlist
        radar_metrics = {
            "1m跌幅": round(drop_1m, 6),
            "3m跌幅": round(drop_3m, 6),
            "正在加速": bool(accelerating),
            "跌破低位": bool(broke_low),
        }
        coin = state.history_data.get(symbol)
        low_7d = float(coin.low_7d) if coin and coin.low_7d > 0 else 0.0
        if low_7d > 0:
            radar_metrics["reference_low"] = low_7d
            radar_metrics["bottom_distance"] = signal_px / low_7d - 1.0
        store.record(
            symbol=symbol,
            strategy_id="radar",
            direction="long",
            decision="admitted",
            signal_price=signal_px,
            setup_type="crash_pool",
            score_model="radar_v1",
            crash_severity_score=score,
            metrics=radar_metrics,
            v4_components=radar_metrics,
            drawdown_24h_ratio=drop_24h,
            left_leg_drawdown_ratio=max(drop_1m, drop_3m),
            config_hash_str=research_config_hash(cfg, "radar"),
            btc_regime=str((state.market_regime or {}).get("label", "")),
            candidate_id=candidate_id,
            discovery_id=discovery_id,
            discovery_source=str(discovery.get("source") or "crash_pool"),
            pool_entered_ts_s=float(discovery.get("entered_ts_s") or time.time()),
            engine_started_ts_s=discovery.get("engine_started_ts_s"),
            first_trade_coverage_s=discovery.get("first_trade_coverage_s"),
            pool_residence_duration_s=max(
                0.0, time.time() - float(discovery.get("entered_ts_s") or time.time())
            ),
            warmup_rank=discovery.get("warmup_rank"),
            crash_rank=discovery.get("crash_rank"),
            was_in_actual_watchlist=actual_before,
            was_in_shadow_elastic_watchlist=shadow_before,
            event_ts_s=capture_ts_s,
        )
        store.record_funnel_event(
            candidate_id=candidate_id, strategy="radar", symbol=symbol,
            discovery_id=discovery_id,
            discovery_source=str(discovery.get("source") or "crash_pool"),
            stage="radar_admitted", decision="passed", reason="crash_pool",
            context={
                "score": score, "drop_1m": drop_1m, "drop_3m": drop_3m,
                "was_in_actual_watchlist": actual_before,
                "was_in_shadow_elastic_watchlist": shadow_before,
            },
            event_ts_s=capture_ts_s,
        )
        shadow = getattr(state, "radar_fourth_shadow", None)
        if shadow is not None:
            shadow.capture(symbol, candidate_id, capture_ts_s, signal_px)
    except Exception as exc:
        log.debug(f"[{symbol}] 雷达研究记录失败: {exc}")


def _ensure_pool_discovery(state: AppState, symbol: str, requested_source: str,
                           now_s: float, *, in_actual: bool = True,
                           in_shadow: bool = True) -> tuple[str, dict]:
    """确保池成员拥有 discovery；预热转急跌时保留同一 discovery。"""
    meta = state.pool_discovery_meta.get(symbol)
    created = meta is None
    if meta is None:
        meta = {
            "discovery_id": new_discovery_id(requested_source, symbol),
            "source": requested_source,
            # source 会被晋级改写成 warmup_promoted_to_crash，初始来源就此丢失。
            # 「预热提上来的」和「直接急跌捕获的」是两条不同的路，得分得开。
            "initial_source": requested_source,
            "promoted_ts_s": None,
            "promoted_from_warmup_rank": None,
            "entered_ts_s": now_s,
            "engine_started_ts_s": None,
            "first_trade_coverage_s": None,
            "warmup_rank": None,
            "crash_rank": None,
            "in_actual_watchlist": bool(in_actual),
            "in_shadow_elastic_watchlist": bool(in_shadow),
        }
        state.pool_discovery_meta[symbol] = meta
    elif requested_source == "crash_pool" and meta.get("source") == "warmup_pool":
        meta.setdefault("initial_source", "warmup_pool")
        # 晋级瞬间 crash_rank 还没赋值，先留下它在预热池排第几时被提上来的
        meta["promoted_from_warmup_rank"] = meta.get("warmup_rank")
        meta["promoted_ts_s"] = now_s
        meta["source"] = "warmup_promoted_to_crash"
        store = getattr(state, "research_store", None)
        if store is not None:
            store.record_funnel_event(
                candidate_id=str(meta["discovery_id"]), strategy="radar", symbol=symbol,
                discovery_id=str(meta["discovery_id"]),
                discovery_source=str(meta["source"]),
                stage="pool_promoted", decision="observed", reason="warmup_to_crash",
                event_ts_s=now_s,
            )
    discovery_id = str(meta["discovery_id"])
    state.research_discovery_ids[symbol] = discovery_id
    if created:
        store = getattr(state, "research_store", None)
        if store is not None:
            store.record_funnel_event(
                candidate_id=discovery_id, strategy="radar", symbol=symbol,
                discovery_id=discovery_id,
                discovery_source=str(meta["source"]),
                stage="pool_entered", decision="observed", reason=requested_source,
                context={
                    "in_actual_watchlist": bool(in_actual),
                    "in_shadow_elastic_watchlist": bool(in_shadow),
                },
                event_ts_s=now_s,
            )
    return discovery_id, meta


def _sync_pool_discoveries(state: AppState, warmup: list[str], crash: list[str],
                           forced: list[str], shadow_warmup: list[str],
                           now_s: float) -> None:
    """同步固定池与弹性影子池的研究归属；不写实际 watchlist。"""
    warmup_ranks = {symbol: rank for rank, symbol in enumerate(shadow_warmup, 1)}
    crash_ranks = {symbol: rank for rank, symbol in enumerate(crash, 1)}
    actual = set(warmup) | set(crash) | set(forced)
    shadow = set(shadow_warmup) | set(crash) | set(forced)
    for symbol in shadow_warmup:
        _, meta = _ensure_pool_discovery(
            state, symbol, "warmup_pool", now_s,
            in_actual=symbol in actual, in_shadow=True,
        )
        meta["warmup_rank"] = warmup_ranks[symbol]
        meta["crash_rank"] = None
    for symbol in crash:
        _, meta = _ensure_pool_discovery(
            state, symbol, "crash_pool", now_s, in_actual=True, in_shadow=True
        )
        meta["crash_rank"] = crash_ranks[symbol]

    store = getattr(state, "research_store", None)
    for symbol, meta in list(state.pool_discovery_meta.items()):
        if symbol not in shadow and not _engine_protected(state, symbol):
            duration = max(0.0, now_s - float(meta.get("entered_ts_s") or now_s))
            if store is not None:
                store.record_funnel_event(
                    candidate_id=str(meta["discovery_id"]), strategy="radar", symbol=symbol,
                    discovery_id=str(meta["discovery_id"]),
                    discovery_source=str(meta.get("source") or ""),
                    stage="pool_exited", decision="closed", reason="selection_removed",
                    context={"pool_residence_duration_s": duration},
                    event_ts_s=now_s,
                )
            state.pool_discovery_meta.pop(symbol, None)
            state.research_discovery_ids.pop(symbol, None)
            continue

        was_actual = bool(meta.get("in_actual_watchlist"))
        was_shadow = bool(meta.get("in_shadow_elastic_watchlist"))
        is_actual = symbol in actual
        is_shadow = symbol in shadow
        if store is not None and was_actual != is_actual:
            store.record_funnel_event(
                candidate_id=str(meta["discovery_id"]), strategy="radar", symbol=symbol,
                discovery_id=str(meta["discovery_id"]),
                discovery_source=str(meta.get("source") or ""),
                stage="actual_pool_entered" if is_actual else "actual_pool_exited",
                decision="observed", reason="fixed_35_15_membership_changed",
                event_ts_s=now_s,
            )
        if store is not None and was_shadow != is_shadow:
            store.record_funnel_event(
                candidate_id=str(meta["discovery_id"]), strategy="radar", symbol=symbol,
                discovery_id=str(meta["discovery_id"]),
                discovery_source=str(meta.get("source") or ""),
                stage="shadow_pool_entered" if is_shadow else "shadow_pool_exited",
                decision="observed", reason="elastic_membership_changed",
                event_ts_s=now_s,
            )
        meta["in_actual_watchlist"] = is_actual
        meta["in_shadow_elastic_watchlist"] = is_shadow
        if store is not None:
            store.link_discovery(
                discovery_id=str(meta["discovery_id"]),
                discovery_source=str(meta.get("source") or ""),
                warmup_rank=meta.get("warmup_rank"),
                crash_rank=meta.get("crash_rank"),
                engine_started_ts_s=meta.get("engine_started_ts_s"),
                first_trade_coverage_s=meta.get("first_trade_coverage_s"),
                pool_residence_duration_s=max(
                    0.0, now_s - float(meta.get("entered_ts_s") or now_s)
                ),
            )


def _select_warmup(coin_map: dict[str, CoinHistory], cfg: Config,
                   state: AppState | None, exclude: set[str],
                   limit: int) -> list[str]:
    dg = getattr(state, "delist_guard", None) if state else None
    current = set(getattr(state, "warmup_list", []) or [])
    if state:
        current |= set(state.watchlist or [])
    scored: list[tuple[str, float]] = []
    for sym, coin in coin_map.items():
        if sym in exclude:
            continue
        if dg and dg.is_delisting(sym):
            continue
        ok, _ = _passes_warmup_filter(coin, cfg, in_watchlist=sym in current)
        if not ok:
            continue
        sc = _calc_warmup_score(coin, cfg)
        if sc <= 0:
            continue
        if sym in current:
            sc += 3.0
        scored.append((sym, sc))
        coin.score = sc
    scored.sort(key=lambda x: x[1], reverse=True)
    return [s for s, _ in scored[:limit]]


def _build_dual_watchlist(coin_map: dict[str, CoinHistory], cfg: Config,
                          state: AppState, silent: bool = False) -> list[str]:
    """合并急跌池 + 预热池 → 统一 watchlist（供 Engine 订阅）。"""
    now = time.time()
    # 清理过期或新加入排除名单的急跌币（有持仓/形态进行中的仍保护）。
    expired = []
    for sym, meta in list(state.crash_meta.items()):
        should_remove = (
            float(meta.get("until", 0)) <= now
            or not _is_target_universe_symbol(sym, cfg)
        )
        if not should_remove:
            coin = coin_map.get(sym)
            px = float(meta.get("signal_px", 0) or 0)
            if px <= 0 and coin and coin.ohlcv:
                px = float(coin.ohlcv[-1][4])
            if coin and px > 0:
                ok, _ = _passes_crash_low_filter(coin, px, cfg)
                if not ok:
                    should_remove = True
        if should_remove and not _engine_protected(state, sym):
            expired.append(sym)
    for sym in expired:
        removed = state.crash_meta.pop(sym, None)
        if removed and not silent:
            name = sym.replace("/USDT:USDT", "")
            log.info(f"[急跌清退] {name} 距7日低过远，移出急跌池")

    crash_ranked = sorted(
        state.crash_meta.items(),
        key=lambda kv: float(kv[1].get("score", 0)),
        reverse=True,
    )
    crash = [s for s, _ in crash_ranked[:cfg.crash_size]]

    # 持仓 / 正在开仓 / 已走到第一脚或回踩阶段的币强制保留。
    forced = []
    protected_engines = [
        sym for sym in state.engine_states
        if _engine_protected(state, sym)
    ]
    for sym in (list(state.positions.keys()) + list(state.pending_open_symbols)
                + protected_engines):
        if sym not in crash and sym not in forced:
            forced.append(sym)
    fourth = getattr(state, "radar_fourth_shadow", None)
    retention_candidates = (fourth.retained_symbols()
                            if fourth is not None and getattr(cfg, "live_r45_entry_source", "legacy") == "fourth"
                            else [])
    for sym in retention_candidates:
        if len(crash) + len(forced) >= cfg.watchlist_size:
            break
        if (sym in coin_map and sym not in crash and sym not in forced
                and _is_target_universe_symbol(sym, cfg)
                and not (state.delist_guard and state.delist_guard.is_delisting(sym))):
            forced.append(sym)

    exclude = set(crash) | set(forced)
    remaining_capacity = max(0, cfg.watchlist_size - len(crash) - len(forced))
    warmup_budget = max(0, min(cfg.warmup_size, remaining_capacity))
    # 弹性池只旁路计算：急跌空位全部借给预热，但绝不写入实际 watchlist。
    shadow_warmup = _select_warmup(
        coin_map, cfg, state, exclude, remaining_capacity
    )
    warmup = shadow_warmup[:warmup_budget]

    result: list[str] = []
    # 必须保留项不能被 WATCHLIST_SIZE 截断；如极端情况下超过上限，宁可临时多开监听。
    for sym in crash + forced:
        if sym not in result:
            result.append(sym)
    for sym in warmup:
        if len(result) >= cfg.watchlist_size:
            break
        if sym not in result:
            result.append(sym)

    shadow_result: list[str] = []
    for sym in crash + forced:
        if sym not in shadow_result:
            shadow_result.append(sym)
    for sym in shadow_warmup:
        if len(shadow_result) >= cfg.watchlist_size:
            break
        if sym not in shadow_result:
            shadow_result.append(sym)

    state.crash_list = list(crash)
    state.warmup_list = list(warmup)
    state.shadow_elastic_watchlist = list(shadow_result)
    _sync_pool_discoveries(state, warmup, crash, forced, shadow_warmup, now)

    effective_config = build_pool_effective_config(cfg)
    snapshot = {
        "evaluated_ts_s": now,
        "mode": "shadow_only",
        "actual_watchlist": list(result),
        "shadow_elastic_watchlist": list(shadow_result),
        "actual_warmup": list(warmup),
        "shadow_warmup": list(shadow_warmup),
        "crash": list(crash),
        "forced": list(forced),
        "fourth_retention_candidates": retention_candidates,
        "borrowed_slot_count": max(0, len(shadow_warmup) - len(warmup)),
        "shadow_only_symbols": [sym for sym in shadow_result if sym not in set(result)],
        "actual_only_symbols": [sym for sym in result if sym not in set(shadow_result)],
        "effective_config": effective_config,
    }
    state.shadow_pool_snapshot = snapshot
    signature = json.dumps(
        [result, shadow_result, warmup, shadow_warmup, crash, forced],
        ensure_ascii=False, separators=(",", ":"),
    )
    if signature != state.shadow_pool_snapshot_signature:
        state.shadow_pool_snapshot_signature = signature
        store = getattr(state, "research_store", None)
        if store is not None and cfg.research_telemetry_enabled:
            store.record_pool_snapshot(
                actual_watchlist=list(result),
                shadow_elastic_watchlist=list(shadow_result),
                actual_warmup=list(warmup), shadow_warmup=list(shadow_warmup),
                crash=list(crash), forced=list(forced),
                borrowed_slot_count=int(snapshot["borrowed_slot_count"]),
                effective_config=effective_config,
                event_ts_s=now,
            )
    if not silent:
        state.evt(
            "📡",
            f"双池 急跌{len(crash)}/{cfg.crash_size} + 预热{len(warmup)}/{cfg.warmup_size} "
            f"→ 监控{len(result)} | 强制{len(forced)} | "
            f"弹性影子{len(shadow_result)}(借{snapshot['borrowed_slot_count']})"
        )
        if crash:
            top = crash[0].replace("/USDT:USDT", "")
            m = state.crash_meta.get(crash[0], {})
            state.evt(
                "⚡",
                f"急跌头名 {top} 分:{float(m.get('score', 0)):.0f} "
                f"1m:{float(m.get('drop_1m', 0))*100:.1f}% "
                f"3m:{float(m.get('drop_3m', 0))*100:.1f}%"
            )
    return result


def _refresh_coin_history_metrics(coin: CoinHistory, cfg: Config | None = None) -> None:
    """增量更新后重算所有依赖日线的历史字段，避免长期运行与冷启动结果漂移。

    cfg 为 None 时回退到 7 日（兼容旧调用点）；传入 cfg 时使用 cfg.daily_new_low_days，
    支持 .env 热调参 DAILY_NEW_LOW_DAYS 在下一轮 scanner 刷新时即时生效。
    """
    if not coin.ohlcv:
        return

    closes  = [c[4] for c in coin.ohlcv]
    lows    = [c[3] for c in coin.ohlcv]
    highs   = [c[2] for c in coin.ohlcv]
    volumes = [c[5] for c in coin.ohlcv]

    new_low_days = cfg.daily_new_low_days if cfg is not None else 7

    coin.atl = min(lows) if lows else 0.0
    coin.ath = max(highs) if highs else 0.0
    coin.low_7d = min(lows[-new_low_days:]) if len(lows) >= new_low_days else min(lows)
    coin.low_30d = min(lows[-30:]) if len(lows) >= 30 else min(lows)
    coin.low_90d = min(lows[-90:]) if len(lows) >= 90 else min(lows)
    coin.high_90d = max(highs[-90:]) if len(highs) >= 90 else max(highs)
    coin.vol_30d_avg = statistics.mean(volumes[-30:]) if len(volumes) >= 30 else statistics.mean(volumes)
    coin.ma20 = statistics.mean(closes[-20:]) if len(closes) >= 20 else 0.0


def _build_coin_history(symbol: str, ohlcv: list, ticker: dict, cfg: Config,
                        funding_rate: float | None = None) -> CoinHistory:
    """从 K 线和 ticker 数据构建 CoinHistory 对象"""
    closes  = [c[4] for c in ohlcv]
    lows    = [c[3] for c in ohlcv]
    highs   = [c[2] for c in ohlcv]
    volumes = [c[5] for c in ohlcv]

    vol_30d_avg = statistics.mean(volumes[-30:]) if len(volumes) >= 30 else (
        statistics.mean(volumes) if volumes else 1.0
    )
    current_close = closes[-1] if closes else 0.0
    vol_24h_usdt  = ticker.get("quoteVolume", current_close * volumes[-1] if volumes else 0)
    if funding_rate is None:
        fr = ticker.get("info", {}).get("lastFundingRate", 0.0)
        try:
            funding_rate = float(fr)
        except (TypeError, ValueError):
            funding_rate = 0.0

    pct_24h = ticker.get("percentage", 0.0) or 0.0
    try:
        pct_24h = float(pct_24h) / 100.0
    except (TypeError, ValueError):
        pct_24h = 0.0

    coin = CoinHistory(
        symbol       = symbol,
        ohlcv        = ohlcv,
        atl          = min(lows) if lows else 0,
        ath          = max(highs) if highs else 0,
        low_90d      = min(lows[-90:]) if len(lows) >= 90 else min(lows) if lows else 0,
        high_90d     = max(highs[-90:]) if len(highs) >= 90 else (max(highs) if highs else 0),
        low_30d      = min(lows[-30:]) if len(lows) >= 30 else min(lows) if lows else 0,
        vol_30d_avg  = vol_30d_avg,
        vol_24h_usdt = vol_24h_usdt,
        funding_rate = funding_rate,
        pct_change_24h = pct_24h,
        window_sec   = cfg.window_for_volume(vol_24h_usdt),
        low_7d       = min(lows[-cfg.daily_new_low_days:]) if len(lows) >= cfg.daily_new_low_days else (min(lows) if lows else 0),
        ma20         = statistics.mean(closes[-20:]) if len(closes) >= 20 else 0.0,
    )
    _refresh_coin_history_metrics(coin, cfg)
    return coin


# ─────────────────────────────────────────────────────────────────────────────
# 主循环
# ─────────────────────────────────────────────────────────────────────────────

async def radar_loop(exchange, state: AppState, cfg: Config) -> None:
    """
    全场雷达：!miniTicker@arr。
    - 双池开启：跟踪短窗跌速（1m/3m），命中则写入急跌名单并重排监控池。
    - 双池关闭：沿用 24h 跌幅穿越触发重排。
    """
    log.info("Radar 启动，开始监听全场 !miniTicker@arr...")
    last_rank_time = 0.0
    dirty = False
    _RERANK_COOLDOWN = 5.0
    _DEEP_DROP_STEP = 0.03

    while True:
        try:
            tickers = await exchange.watch_tickers()

            state.radar_active = True
            state.radar_coin_count = len(tickers)
            state.radar_last_update_ts = time.time()

            now = time.time()
            fourth_shadow = getattr(state, "radar_fourth_shadow", None)
            if fourth_shadow is not None:
                fourth_shadow.prune(int(now * 1000))
                if (getattr(cfg, "live_r45_entry_source", "legacy") == "fourth"
                        and fourth_shadow.retained_symbols() != state.shadow_pool_snapshot.get("fourth_retention_candidates", [])):
                    dirty = True
            if state.system_paused:
                continue
            dual = getattr(cfg, "dual_pool_enabled", False)
            # 最短观察时间到了就主动重排，不能等 10 分钟日线刷新才退出急跌池。
            if dual and any(
                float(meta.get("until", 0)) <= now
                and not _engine_protected(state, sym)
                for sym, meta in state.crash_meta.items()
            ):
                dirty = True
            # 排除名单热调后立即把空闲币移出，不必等下一次 10 分钟日线刷新。
            if dual and any(
                not _is_target_universe_symbol(sym, cfg)
                and not _engine_protected(state, sym)
                for sym in state.watchlist
            ):
                dirty = True
            threshold = -cfg.drop24h_entry_min
            history_snapshot = state.history_data
            crash_hits: list[str] = []

            for sym, ticker in tickers.items():
                crossed_24h = False
                last_px = ticker.get("last") or ticker.get("close") or 0.0
                try:
                    last_px = float(last_px or 0.0)
                except (TypeError, ValueError):
                    last_px = 0.0
                if last_px > 0:
                    _ring_push(sym, now, last_px)
                    state.radar_prices[sym] = last_px
                    if fourth_shadow is not None:
                        try:
                            high = float(ticker.get("high") or 0)
                        except (TypeError, ValueError):
                            high = 0.0
                        if high >= last_px:
                            state.radar_24h_highs[sym] = high
                        else:
                            state.radar_24h_highs.pop(sym, None)

                coin = history_snapshot.get(sym)
                if coin:
                    old_pct = coin.pct_change_24h or 0.0
                    coin.vol_24h_usdt = ticker.get("quoteVolume", coin.vol_24h_usdt)
                    coin.window_sec = cfg.window_for_volume(coin.vol_24h_usdt)
                    raw_pct = ticker.get("percentage")
                    if raw_pct is not None:
                        try:
                            coin.pct_change_24h = float(raw_pct) / 100.0
                        except (TypeError, ValueError):
                            pass
                    new_pct = coin.pct_change_24h
                    if old_pct > threshold and new_pct <= threshold:
                        crossed_24h = True
                        dirty = True
                    elif old_pct <= threshold and new_pct > threshold:
                        dirty = True
                    if new_pct <= threshold and old_pct <= threshold:
                        if int(old_pct / _DEEP_DROP_STEP) != int(new_pct / _DEEP_DROP_STEP):
                            dirty = True

                if not dual:
                    continue
                coin = history_snapshot.get(sym)
                if not coin:
                    continue
                # 急跌短窗：必须已在 history（冷启动/增量已拉过日线）
                drop_1m = _window_drop(sym, now, 60.0)
                drop_3m = _window_drop(sym, now, 180.0)
                accelerating = _is_drop_accelerating(sym, now)
                hit = drop_1m >= cfg.crash_drop_1m or drop_3m >= cfg.crash_drop_3m
                if not hit:
                    # 只有本次真的刚跌破 24h 门槛，且短窗仍在加速，才走较宽松的补充入口。
                    if (crossed_24h and accelerating
                            and drop_1m >= cfg.crash_drop_1m * 0.6):
                        hit = True
                if not hit:
                    continue
                already_watched = sym in state.watchlist
                ok, _ = _passes_base_universe(
                    coin, cfg, in_watchlist=already_watched
                )
                if not ok:
                    continue
                dg = getattr(state, "delist_guard", None)
                if dg and dg.is_delisting(sym):
                    continue
                ok_low, low_reason = _passes_crash_low_filter(coin, last_px, cfg)
                if not ok_low:
                    log.debug(
                        f"[急跌过滤] {sym.replace('/USDT:USDT', '')} {low_reason}"
                    )
                    continue
                broke_low = bool(coin.low_7d > 0 and last_px > 0 and last_px <= coin.low_7d * 1.01)
                d24 = coin.pct_change_24h
                # 大涨后的普通回撤不占抄底急跌位；真正超过 6% 的闪崩仍允许观察。
                if d24 >= 0.20 and not broke_low and max(drop_1m, drop_3m) < 0.06:
                    continue
                score = _calc_crash_score(
                    drop_1m, drop_3m, d24, broke_low, accelerating
                )
                reason = f"1m={drop_1m*100:.2f}% 3m={drop_3m*100:.2f}%"
                admit_status, evicted = _admit_crash(
                    state, cfg, sym, score, reason, drop_1m, drop_3m, d24, last_px
                )
                # 普通重复命中只更新现场数据，不反复触发监控池重排。
                if admit_status in ("added", "upgraded"):
                    dirty = True
                if admit_status == "added":
                    crash_hits.append(sym)
                    log.info(
                        f"[急跌捕获] {sym.replace('/USDT:USDT', '')} "
                        f"score={score:.1f} {reason} 24h={d24*100:.1f}%"
                    )
                    if evicted:
                        log.info(
                            f"[急跌替换] {evicted.replace('/USDT:USDT', '')} → "
                            f"{sym.replace('/USDT:USDT', '')}"
                        )
                    _record_radar_capture(
                        state, cfg, sym, last_px, score, drop_1m, drop_3m,
                        d24, accelerating, broke_low,
                    )
                elif admit_status == "upgraded":
                    log.info(
                        f"[急跌升级] {sym.replace('/USDT:USDT', '')} "
                        f"score={score:.1f} {reason}"
                    )

            btc_ticker = tickers.get("BTC/USDT:USDT")
            if btc_ticker is not None:
                raw_btc = btc_ticker.get("percentage")
                if raw_btc is not None:
                    try:
                        state.btc_pct_change_24h = float(raw_btc) / 100.0
                    except (TypeError, ValueError):
                        pass

            if dirty and (now - last_rank_time >= _RERANK_COOLDOWN):
                dirty = False
                snap = dict(state.history_data)
                new_watchlist = _rank_and_select(snap, cfg, state, silent=True)
                async with state.lock:
                    if set(new_watchlist) != set(state.watchlist):
                        added = set(new_watchlist) - set(state.watchlist)
                        state.watchlist = new_watchlist
                        state.watchlist_event.set()
                        if added:
                            names = [s.replace("/USDT:USDT", "") for s in added]
                            state.radar_alerts += 1
                            state.radar_last_alert = ",".join(names)
                            log.info(f"Radar 触发监控池更新，新增: {names}")
                            tag = "急跌" if crash_hits else "闪崩"
                            state.evt("⚡", f"雷达捕获{tag} → 新增: {','.join(names)}")
                last_rank_time = now

        except asyncio.CancelledError:
            break
        except Exception as e:
            state.radar_active = False
            log.warning(f"Radar 异常: {e}")
            await asyncio.sleep(5)


async def scanner_loop(exchange, state: AppState, cfg: Config) -> None:
    """
    Scanner 主协程：
    1. 冷启动：拉取全场历史日线，完成初次评分
    2. 每 cfg.scan_interval 秒增量更新，输出新 watchlist
    """
    log.info("Scanner 启动，开始冷启动全量拉取...")

    # ── 第一步：获取所有 USDT 永续合约列表 ──────────────────────────
    try:
        markets = await exchange.load_markets()
    except Exception as e:
        log.error(f"load_markets 失败: {e}")
        return

    # 用交易所元数据识别并排除金属/股票/指数等 TradFi 永续（自动覆盖所有 xStocks/商品）
    _refresh_non_crypto_symbols(markets)

    symbols = [
        s for s, m in markets.items()
        if m.get("quote") == "USDT"
        and m.get("type") == "swap"
        and m.get("active", False)
        and ":USDT" in s
        and _is_crypto_perp(m)
        and _is_target_universe_symbol(s, cfg)
    ]
    log.info(f"共发现 {len(symbols)} 个 USDT 永续合约")
    state.evt("📡", f"发现 {len(symbols)} 个 USDT 永续合约")

    # ── 下架币检测 ──────────────────────────────────────────────────
    delist_guard = DelistGuard(exchange)
    try:
        delist_found = await delist_guard.refresh(force=True)
        if delist_found:
            log.warning(f"下架检测: {len(delist_found)} 个币种被标记")
            state.evt("⛔", f"检测到 {len(delist_found)} 个下架/异常币种")
        before = len(symbols)
        symbols = [s for s in symbols if not delist_guard.is_delisting(s)]
        removed = before - len(symbols)
        if removed:
            log.info(f"已过滤 {removed} 个下架/异常币种")
            state.evt("⛔", f"已过滤 {removed} 个下架/异常币种")
    except Exception as e:
        log.warning(f"下架检测异常(不影响主流程): {e}")
    async with state.lock:
        state.delist_guard = delist_guard
    async with state.lock:
        state.scanned_count = len(symbols)

    # ── 第二步：拉取历史日线（优先使用本地缓存）────────────────────────
    sem = asyncio.Semaphore(cfg.scan_concurrency)
    total = len(symbols)

    cached_map, cache_ts = _load_cache()
    cache_age = time.time() - cache_ts if cache_ts else float("inf")
    use_cache = bool(cached_map) and cache_age < CACHE_MAX_AGE
    # 缓存 < 1h 时只拉增量的前 100 个币（其余直接用缓存），大幅加速重启
    fast_mode = use_cache and cache_age < 3600

    if fast_mode:
        cached_count = sum(1 for s in symbols if s in cached_map)
        state.evt("📡", f"缓存命中({cached_count}币 {cache_age/60:.0f}分前) → 快速增量")
        log.info(f"快速增量模式 | 缓存{cached_count}币 | 年龄{cache_age/60:.0f}分钟")
    elif use_cache:
        cached_count = sum(1 for s in symbols if s in cached_map)
        state.evt("📡", f"缓存过期({cache_age/3600:.1f}h) → 全量增量更新 {total} 币")
        log.info(f"全量增量模式 | 缓存{cached_count}币 | 年龄{cache_age/60:.0f}分钟")
    else:
        state.evt("📡", f"无有效缓存 → 全量拉取 {total} 个币种历史日线...")

    ohlcv_map: dict[str, list] = {}

    if fast_mode:
        for sym in symbols:
            if sym in cached_map:
                ohlcv_map[sym] = list(cached_map[sym])

        wl_set = set(state.watchlist)
        priority = [s for s in symbols if s in wl_set]
        try:
            pre_tickers = await fetch_tickers_shared(exchange, state)
            ticker_drops = []
            for s in symbols:
                if s not in wl_set:
                    t = pre_tickers.get(s, {})
                    pct = t.get("percentage")
                    if pct is not None:
                        try:
                            pct_f = float(pct)
                        except (TypeError, ValueError):
                            continue
                        if pct_f < -3:
                            ticker_drops.append((s, pct_f))
            ticker_drops.sort(key=lambda x: x[1])
            hot_drops = [s for s, _ in ticker_drops[:80]]
        except Exception as e:
            log.warning(f"快速模式预拉 ticker 失败: {e}，退回前100策略")
            hot_drops = [s for s in symbols if s not in wl_set][:80]

        fetch_syms = list(dict.fromkeys(priority + hot_drops))
        ftotal = len(fetch_syms)
        state.evt("📡", f"智能刷新 {ftotal} 币（监控{len(priority)} + 急跌{len(hot_drops)}）")
        done_count = 0
        progress_step = max(1, ftotal // 8)

        async def _incr_fetch(sym: str) -> tuple[str, list]:
            base = list(cached_map.get(sym, []))
            return sym, await _fetch_incremental_daily(exchange, sym, base, sem)

        for fut in asyncio.as_completed([_incr_fetch(s) for s in fetch_syms]):
            sym, data = await fut
            ohlcv_map[sym] = data
            done_count += 1
            if done_count % progress_step == 0 or done_count == ftotal:
                state.evt("📡", f"增量刷新 {done_count}/{ftotal} ({done_count*100//ftotal}%)")
    else:
        # 全量模式
        done_count = 0
        progress_step = max(1, total // 15)

        async def _fetch_with_key(sym: str) -> tuple[str, list]:
            if use_cache and sym in cached_map:
                return sym, await _fetch_incremental_daily(
                    exchange, sym, list(cached_map[sym]), sem
                )
            async with sem:
                return sym, await _fetch_full_daily(exchange, sym)

        for fut in asyncio.as_completed([_fetch_with_key(s) for s in symbols]):
            sym, data = await fut
            ohlcv_map[sym] = data
            done_count += 1
            if done_count % progress_step == 0 or done_count == total:
                pct = done_count * 100 // total
                state.evt("📡", f"日线数据 {done_count}/{total} ({pct}%)")

    all_ohlcv = [ohlcv_map.get(sym, []) for sym in symbols]

    _save_cache(ohlcv_map)
    mode_label = "快速" if fast_mode else ("增量" if use_cache else "全量")
    state.evt("📡", f"日线数据就绪 ✓ ({mode_label})")

    # ── 第三步：拉取全场 ticker（24h 数据）+ 资金费率 ─────────────
    try:
        tickers = await fetch_tickers_shared(exchange, state)
    except Exception as e:
        log.error(f"fetch_tickers 失败，放弃本轮冷启动评分: {e}")
        state.evt("⚠️", "Scanner 冷启动获取 ticker 失败，本轮不更新 watchlist")
        raise

    funding_rates: dict = {}
    try:
        funding_rates = await exchange.fetch_funding_rates()
        log.info(f"资金费率拉取成功 | {len(funding_rates)} 个币种")
    except Exception as e:
        log.warning(f"fetch_funding_rates 失败: {e}，评分中资金费率维度将为 0")

    # ── 第四步：构建 CoinHistory，评分排序 ──────────────────────────
    coin_map: dict[str, CoinHistory] = {}
    for sym, ohlcv in zip(symbols, all_ohlcv):
        if not ohlcv or len(ohlcv) < 7:
            continue
        ticker = tickers.get(sym, {})
        fr_info = funding_rates.get(sym)
        fr = fr_info.get("fundingRate") if fr_info else None
        coin   = _build_coin_history(sym, ohlcv, ticker, cfg, funding_rate=fr)
        if coin.funding_rate != 0.0:
            coin.funding_history = [(time.time(), coin.funding_rate)]
        coin_map[sym] = coin

    new_watchlist = _rank_and_select(coin_map, cfg, state)

    async with state.lock:
        state.history_data = coin_map
        state.watchlist    = new_watchlist

    state.watchlist_event.set()
    state.evt("📡", f"冷启动完成 → 监控池 {len(new_watchlist)}")
    if getattr(cfg, "dual_pool_enabled", False):
        log.info(
            f"冷启动完成，双池 急跌{len(state.crash_list)}/{cfg.crash_size} "
            f"+ 预热{len(state.warmup_list)}/{cfg.warmup_size} → 监控{len(new_watchlist)}："
            f"{new_watchlist[:5]}..."
        )
    else:
        log.info(f"冷启动完成，监控池({len(new_watchlist)})：{new_watchlist[:5]}...")
    _log_watchlist(coin_map, new_watchlist)

    # P1 预选 episode 影子账本：旁路协程，不改实盘预热/watchlist
    episode_task = asyncio.create_task(
        _warmup_episode_shadow_loop(exchange, state, cfg),
        name="warmup_episode_shadow",
    )
    episode_task.add_done_callback(
        lambda t: log.debug("warmup_episode_shadow 退出: %s", t.exception())
        if not t.cancelled() and t.exception() else None
    )

    # ── 第五步：进入增量更新循环 ──────────────────────────────────────
    while True:
        await asyncio.sleep(cfg.scan_interval)

        if state.system_paused:
            log.info("系统已暂停，跳过 Scanner 更新")
            continue

        log.info("Scanner 增量更新开始...")
        try:
            # 每轮增量更新也刷新下架检测
            async with state.lock:
                dg = getattr(state, "delist_guard", None)
            if dg:
                try:
                    new_delist = await dg.refresh()
                    if new_delist:
                        log.warning(f"增量更新发现新下架币: {new_delist}")
                        state.evt("⛔", f"新增 {len(new_delist)} 个下架币")
                except Exception as e:
                    log.debug(f"增量下架检测异常: {e}")

            new_tickers = await _incremental_update(exchange, state, cfg, tickers)
            if new_tickers:
                tickers = new_tickers
        except Exception as e:
            log.error(f"Scanner 增量更新异常: {e}", exc_info=True)


async def _incremental_update(exchange, state: AppState, cfg: Config,
                               last_tickers: dict) -> dict | None:
    """
    按 scan_interval：拉最新日线 + 最新 ticker，重新评分，更新 watchlist
    返回最新 tickers 供下一轮使用
    """
    try:
        tickers = await fetch_tickers_shared(exchange, state)
    except Exception as e:
        log.warning(f"fetch_tickers 增量更新失败: {e}")
        tickers = last_tickers

    funding_rates: dict = {}
    try:
        funding_rates = await exchange.fetch_funding_rates()
    except Exception as e:
        log.warning(f"fetch_funding_rates 增量更新失败: {e}")

    async with state.lock:
        coin_map = dict(state.history_data)

    # 只拉当前监控 + 候选池（前 50 名）的最新 K 线
    # 避免每次都拉全场 300 个币
    sem = asyncio.Semaphore(cfg.scan_concurrency)
    update_symbols = list(coin_map.keys())

    async def update_one(sym: str) -> None:
        async with sem:
            try:
                latest = await exchange.fetch_ohlcv(sym, "1d", limit=3)
                if not latest:
                    return
                async with state.lock:
                    if sym in state.history_data:
                        old = state.history_data[sym].ohlcv
                        if old:
                            last_old_ts = old[-1][0]
                            new_bars = [b for b in latest if b[0] >= last_old_ts]
                            if new_bars and new_bars[0][0] == last_old_ts:
                                old[-1] = new_bars[0]
                                new_bars = new_bars[1:]
                            old.extend(new_bars)
                        else:
                            old.extend(latest)
                        state.history_data[sym].ohlcv = old
            except Exception as e:
                log.debug(f"更新 {sym} 日线失败: {e}")

    await asyncio.gather(*[update_one(s) for s in update_symbols])

    # 增量纳入新币前刷新 TradFi 元数据，避免新上的股票/商品永续漏进 history_data
    markets: dict = getattr(exchange, "markets", None) or {}
    try:
        unknown = [
            s for s in tickers
            if isinstance(s, str) and s.endswith(":USDT") and "/USDT:" in s
            and s not in coin_map and s not in markets
        ]
        if unknown or not markets:
            markets = await exchange.load_markets(reload=True)
        _refresh_non_crypto_symbols(markets)
    except Exception as e:
        log.debug(f"增量 TradFi 元数据刷新失败(沿用旧集合): {e}")

    known_syms = set(coin_map.keys())
    new_found = [
        s for s in tickers
        if s.endswith(":USDT") and "/USDT:" in s
        and s not in known_syms
        and _is_crypto_perp(markets.get(s) or {})
        and _is_target_universe_symbol(s, cfg)
    ]
    if new_found:
        add_count = 0
        for sym in new_found[:20]:
            try:
                async with sem:
                    ohlcv = await _fetch_full_daily(exchange, sym)
                if ohlcv and len(ohlcv) >= 7:
                    ticker = tickers.get(sym, {})
                    fr_info = funding_rates.get(sym)
                    fr = fr_info.get("fundingRate") if fr_info else None
                    coin = _build_coin_history(sym, ohlcv, ticker, cfg, funding_rate=fr)
                    if coin.funding_rate != 0.0:
                        coin.funding_history = [(time.time(), coin.funding_rate)]
                    async with state.lock:
                        state.history_data[sym] = coin
                    add_count += 1
            except Exception as e:
                log.debug(f"新币 {sym} 拉取失败: {e}")
        if add_count:
            log.info(f"新币检测: 发现 {len(new_found)} 个，成功纳入 {add_count} 个")
            state.evt("📡", f"发现 {add_count} 个新币种并纳入监控")

    # 重新计算评分 + ticker 更新 + R45 指标刷新
    async with state.lock:
        for sym, coin in state.history_data.items():
            ticker = tickers.get(sym, {})
            if ticker:
                coin.vol_24h_usdt  = ticker.get("quoteVolume", coin.vol_24h_usdt)
                coin.window_sec    = cfg.window_for_volume(coin.vol_24h_usdt)
                raw_pct = ticker.get("percentage", 0.0) or 0.0
                try:
                    coin.pct_change_24h = float(raw_pct) / 100.0
                except (TypeError, ValueError):
                    pass
            fr_info = funding_rates.get(sym)
            if fr_info:
                fr = fr_info.get("fundingRate")
                if fr is not None:
                    try:
                        new_fr = float(fr)
                        coin.funding_rate = new_fr
                        now_t = time.time()
                        coin.funding_history.append((now_t, new_fr))
                        cutoff = now_t - 7200
                        coin.funding_history = [
                            h for h in coin.funding_history if h[0] >= cutoff
                        ]
                    except (TypeError, ValueError):
                        pass
            if coin.ohlcv:
                _refresh_coin_history_metrics(coin, cfg)

        new_watchlist = _rank_and_select(state.history_data, cfg, state)
        state.watchlist = new_watchlist
        state.watchlist_event.set()

    state.evt("📡", f"增量更新完成 → 监控池 {len(new_watchlist)}")
    log.info(f"Scanner 增量更新完成，监控池: {new_watchlist[:5]}...")
    return tickers


def _rank_and_select(coin_map: dict[str, CoinHistory], cfg: Config,
                     state: AppState | None = None, silent: bool = False) -> list[str]:
    """对所有币种评分，返回前 N 名的 symbol 列表。

    DUAL_POOL_ENABLED 时走预热+急跌双池；否则沿用 24h 跌幅硬门 + 阶梯分。
    """
    if state is not None and getattr(cfg, "dual_pool_enabled", False):
        return _build_dual_watchlist(coin_map, cfg, state, silent=silent)

    scored = []
    keep_existing = []
    hard_rejected = 0
    no_low = 0
    dg = getattr(state, "delist_guard", None) if state else None
    current_watchlist = set(state.watchlist) if state else set()

    for sym, coin in coin_map.items():
        if dg and dg.is_delisting(sym):
            coin.score = 0.0
            coin.level = NewLowLevel.NONE
            hard_rejected += 1
            continue

        in_wl = sym in current_watchlist
        ok, reason = _passes_hard_filter(coin, cfg, in_watchlist=in_wl)
        if not ok:
            coin.score = 0.0
            coin.level = NewLowLevel.NONE
            hard_rejected += 1
            if not silent and coin.pct_change_24h <= -0.05:
                name = sym.replace("/USDT:USDT", "")
                log.info(f"[过滤] {name} 24h:{coin.pct_change_24h*100:+.1f}% vol:{coin.vol_24h_usdt/1e6:.1f}M 被排除: {reason}")
            continue

        score, level = _calc_score(coin, cfg)

        if score == 0:
            if in_wl:
                # 已在监控池但评分归零（跌幅回到阈值附近）→ 保留，给最低分
                coin.score = 1.0
                coin.level = NewLowLevel.DROP24H
                keep_existing.append((sym, 1.0))
            else:
                coin.level = NewLowLevel.NONE
                no_low += 1
            continue

        coin.score = score
        coin.level = level
        scored.append((sym, score))

    scored.sort(key=lambda x: x[1], reverse=True)

    # ── 防末位洗牌：已在监控池的币享有分数优势，避免分数接近的币反复互换 ──
    _INCUMBENT_BONUS = 3.0  # 旧币加 3 分优势，新币必须高出 3 分才能替换
    scored_with_bias = []
    for sym, sc in scored:
        biased = sc + _INCUMBENT_BONUS if sym in current_watchlist else sc
        scored_with_bias.append((sym, biased, sc))
    scored_with_bias.sort(key=lambda x: x[1], reverse=True)

    result_set = set()
    result = []
    for sym, _, _ in scored_with_bias:
        if len(result) >= cfg.watchlist_size:
            break
        result.append(sym)
        result_set.add(sym)

    for sym, _ in keep_existing:
        if sym not in result_set and len(result) < cfg.watchlist_size:
            result.append(sym)
            result_set.add(sym)

    if state and not silent:
        total = len(coin_map)
        passed = len(scored)
        state.evt("📡", f"筛选 {total}币 → 硬过滤淘汰{hard_rejected} → 非低位{no_low} → 候选{passed} → 保留{len(keep_existing)} → 前{len(result)}")
        for sym, sc in scored[:5]:
            c = coin_map[sym]
            name = sym.replace("/USDT:USDT", "")
            drop_str = f" 24h:{c.pct_change_24h*100:+.1f}%" if c.pct_change_24h else ""
            state.evt("📡", f"  ✓ {name} {c.level.value} 评分:{sc:.0f}{drop_str}")

    return result


def _log_watchlist(coin_map: dict[str, CoinHistory], watchlist: list[str]) -> None:
    """将监控列表写入日志，便于运维 tail -f 查看"""
    log.info("=" * 60)
    log.info("当前监控列表")
    log.info("=" * 60)
    for sym in watchlist:
        coin = coin_map.get(sym)
        if not coin:
            continue
        current = coin.ohlcv[-1][4] if coin.ohlcv else 0
        log.info(
            f"{sym:<28} | {coin.level.value:<12} | 评分:{coin.score:.0f} | "
            f"现价:{current:.6f} | 费率:{coin.funding_rate*100:.4f}%"
        )
    log.info("=" * 60)


# ─────────────────────────────────────────────────────────────────────────────
# P1：预选红柱 episode 影子旁路（只写 research，不改实盘预热排序）
# ─────────────────────────────────────────────────────────────────────────────

async def _warmup_episode_shadow_loop(exchange, state: AppState, cfg: Config) -> None:
    """按 SHADOW_DUAL_REFRESH_SEC 拉取 1m K 线，维护 episode 事件账本。"""
    from core.shadow_dual_cfg import load_shadow_dual_config, money_key_blacklist_hits

    hits = money_key_blacklist_hits()
    if hits:
        log.warning("SHADOW_DUAL 检测到伪装真钱键（已忽略）: %s", ",".join(hits))
    log.info("预选 episode 影子旁路已启动（不改实盘预热）")
    while True:
        dual_cfg = load_shadow_dual_config()
        await asyncio.sleep(max(30.0, float(dual_cfg.refresh_sec)))
        if not dual_cfg.enabled:
            continue
        if state.system_paused:
            continue
        if not getattr(cfg, "research_telemetry_enabled", False):
            continue
        if not getattr(cfg, "dual_pool_enabled", False):
            continue
        try:
            await _refresh_warmup_episode_shadow(exchange, state, cfg, dual_cfg)
        except Exception as exc:
            log.debug("warmup episode 影子刷新失败: %s", exc)


async def _refresh_warmup_episode_shadow(
    exchange, state: AppState, cfg: Config, dual_cfg,
) -> None:
    """对 shadow_warmup 前 N 币拉 1m OHLCV → tracker → 写 shadow.db。"""
    from core.shadow import current_code_version
    from core.warmup_episode_shadow import get_warmup_episode_tracker

    snap = getattr(state, "shadow_pool_snapshot", None) or {}
    shadow_warmup = list(snap.get("shadow_warmup") or state.warmup_list or [])
    if not shadow_warmup:
        return
    store = getattr(state, "research_store", None)
    if store is None:
        return

    actual_watch = set(snap.get("actual_watchlist") or state.watchlist or [])
    actual_warmup = set(snap.get("actual_warmup") or state.warmup_list or [])
    shadow_set = set(shadow_warmup)
    ranks = {sym: i for i, sym in enumerate(shadow_warmup, 1)}
    targets = shadow_warmup[: max(1, int(dual_cfg.max_symbols_per_refresh))]

    tracker = get_warmup_episode_tracker()
    # 热更新阈值时重建 cfg（tracker 持有引用）
    tracker.cfg = dual_cfg
    mode = dual_cfg.default_validation_mode or "b"
    cfg_hash = research_config_hash(cfg, "radar")
    code_ver = current_code_version()
    limit = max(60, int(dual_cfg.fetch_1m_limit))
    sem = asyncio.Semaphore(min(8, max(2, cfg.scan_concurrency // 2 or 4)))

    async def _one(sym: str) -> None:
        async with sem:
            try:
                bars = await exchange.fetch_ohlcv(sym, "1m", limit=limit)
            except Exception as exc:
                log.debug("warmup episode 拉 1m 失败 %s: %s", sym, exc)
                return
        if not bars:
            return
        coin = (state.history_data or {}).get(sym)
        low7 = low30 = None
        if coin is not None:
            try:
                v7 = float(getattr(coin, "low_7d", 0) or 0)
                low7 = v7 if v7 > 0 else None
            except (TypeError, ValueError):
                low7 = None
            try:
                v30 = float(getattr(coin, "low_30d", 0) or 0)
                low30 = v30 if v30 > 0 else None
            except (TypeError, ValueError):
                low30 = None
        high24 = None
        if coin and coin.ohlcv and len(coin.ohlcv) >= 1:
            # 日线近 1 根高点作粗 24h 高近似；缺则跳过 dd24 门
            try:
                high24 = float(coin.ohlcv[-1][2])
            except (TypeError, ValueError, IndexError):
                high24 = None
        try:
            events = tracker.process_bars(
                sym, bars, low7=low7, low30=low30, high24=high24,
            )
        except Exception as exc:
            log.debug("warmup episode 状态机失败 %s: %s", sym, exc)
            return
        in_actual = sym in actual_watch
        in_sw = sym in shadow_set
        # validation_mode=b：账本全写；宣称「提前盯住」须 in_actual_watchlist=1
        for ev in events:
            try:
                store.record_warmup_episode_event(
                    symbol=sym,
                    kind=ev.kind,
                    event_ts_s=ev.event_ts_s,
                    peak_vol=ev.peak_vol,
                    episode_low=ev.episode_low,
                    cont_hits=ev.cont_hits,
                    peak_resets=ev.peak_resets,
                    cascade_level=ev.cascade_level,
                    warmup_escalated=ev.warmup_escalated,
                    first_hit_ts_s=ev.first_hit_ts_s,
                    last_hit_ts_s=ev.last_hit_ts_s,
                    break_reason=ev.break_reason,
                    validation_mode=mode,
                    in_actual_watchlist=in_actual,
                    in_shadow_warmup=in_sw,
                    shadow_rank=ranks.get(sym),
                    config_hash=cfg_hash,
                    config_hash_schema="trading_cfg_v1",
                    code_version=code_ver,
                    metrics={
                        **(ev.metrics or {}),
                        "in_actual_warmup": sym in actual_warmup,
                    },
                )
            except Exception as exc:
                log.debug("warmup episode 写入失败 %s: %s", sym, exc)

    await asyncio.gather(*[_one(s) for s in targets])
