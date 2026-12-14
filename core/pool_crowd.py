"""预选/急跌池的 24h 合约结构采集。

进池立即拉取，之后每 15 分钟刷新。小时级原始点去重写入 ResearchStore，
纸仓快照复制同一批次的冻结摘要；其中完整且新鲜的 OI 24h 变化可被
R45 持续下坠门只读使用。采集模块不接触 OMS 或下单。
"""
from __future__ import annotations

import asyncio
import time
from typing import Any, Callable, Optional

from services.logger import get_logger

log = get_logger("pool-crowd")

FEATURE_VERSION = "pool_crowd_v2"
_TREND_PERIOD = "1h"
# 24 个完整小时间隔需要 25 个端点；24 根只能覆盖约 23 小时。
_TREND_BARS = 25
_TREND_WINDOW_S = 86400.0
_MIN_TREND_COVERAGE_S = 23.5 * 3600.0
_MAX_TREND_COVERAGE_S = 25.0 * 3600.0
_MAX_HOURLY_GAP_S = 1.5 * 3600.0
_MAX_SOURCE_AGE_S = 2.0 * 3600.0
_FUNDING_FETCH_BARS = 32
_REFRESH_S = 900.0
_FAILED_RETRY_S = 60.0
_LOOP_SLEEP_S = 15.0
_RETENTION_S = 30 * 86400.0
_CACHE_EXIT_GRACE_S = 30 * 60.0
_MAX_CONCURRENCY = 3
_MAX_NEW_PER_CYCLE = 8
_MAX_STALE_PER_CYCLE = 4

_SNAP_KEYS: tuple[str, ...] = (
    "top_trader_account_ls_ratio",
    "top_trader_position_ls_ratio",
    "global_account_ls_ratio",
    "top_trader_account_ls_ratio_24h_ago",
    "top_trader_position_ls_ratio_24h_ago",
    "global_account_ls_ratio_24h_ago",
    "top_trader_account_ls_delta_24h",
    "top_trader_position_ls_delta_24h",
    "global_account_ls_delta_24h",
    "ls_account_vs_position_gap",
    "oi_24h_current",
    "oi_change_24h_ratio",
    "oi_24h_ago",
    "oi_bars_24h",
    "oi_notional_24h_current",
    "oi_notional_24h_ago",
    "oi_notional_change_24h_ratio",
    "taker_buy_volume_24h",
    "taker_sell_volume_24h",
    "taker_buy_sell_ratio_24h",
    "taker_buy_sell_ratio",
    "basis_ratio",
    "basis_ratio_24h_ago",
    "basis_ratio_delta_24h",
    "funding_rate_history_current",
    "funding_rate_delta_24h",
    "funding_rate_24h_ago",
    "funding_rate_max_24h",
    "funding_interval_s",
    "funding_expected_points_24h",
    "crowd_fetched_ts_s",
    "crowd_age_s",
    "crowd_fetch_ok",
    "crowd_fetch_complete",
    "crowd_endpoints_complete",
    "crowd_all_required_complete_24h",
    "crowd_bundle_id",
    "crowd_success_metrics",
    "crowd_failed_metrics",
    "crowd_feature_version",
    "ls_trend_period",
    "ls_trend_window_s",
    "oi_trend_period",
    "oi_trend_window_s",
    "crowd_metric_status",
)


def _f(v: Any) -> Optional[float]:
    try:
        if v is None:
            return None
        return float(v)
    except (TypeError, ValueError):
        return None


def _ts_ms(v: Any) -> Optional[int]:
    ts = _f(v)
    if ts is None or ts <= 0:
        return None
    if ts < 1e11:
        ts *= 1000.0
    return int(ts)


def _pair(exchange, symbol: str) -> str:
    try:
        markets = getattr(exchange, "markets", None) or {}
        market = markets.get(symbol) or {}
        raw = (market.get("info") or {}).get("symbol") or market.get("id")
    except Exception:
        raw = None
    return str(raw or symbol.split(":")[0].replace("/", "")).upper()


def _series_ends(vals: list[float]) -> tuple[Optional[float], Optional[float], Optional[float]]:
    if not vals:
        return None, None, None
    last, first = vals[-1], vals[0]
    if len(vals) < 2:
        return last, first, None
    return last, first, last - first


def _row_ts(row: dict) -> Optional[int]:
    return _ts_ms(
        row.get("timestamp")
        or row.get("time")
        or row.get("fundingTime")
        or (row.get("info") or {}).get("timestamp")
    )


def _points(rows, getter: Callable[[dict], Optional[float]]) -> list[tuple[int, float]]:
    seq = rows if isinstance(rows, list) else ([rows] if isinstance(rows, dict) else [])
    dated: dict[int, float] = {}
    for row in seq:
        if not isinstance(row, dict):
            continue
        ts = _row_ts(row)
        value = getter(row)
        if ts is not None and value is not None:
            dated[ts] = value
    return sorted(dated.items())[-_TREND_BARS:]


def _coverage(points: list[tuple[int, float]]) -> float:
    if len(points) < 2:
        return 0.0
    return max(0.0, (points[-1][0] - points[0][0]) / 1000.0)


def _max_gap(points: list[tuple[int, float]]) -> float:
    if len(points) < 2:
        return 0.0
    return max((right[0] - left[0]) / 1000.0 for left, right in zip(points, points[1:]))


def _source_age(points: list[tuple[int, float]], *, now_s: float | None = None) -> Optional[float]:
    if not points:
        return None
    now = float(now_s if now_s is not None else time.time())
    return max(0.0, now - points[-1][0] / 1000.0)


def _complete_hourly(points: list[tuple[int, float]]) -> bool:
    coverage_s = _coverage(points)
    age_s = _source_age(points)
    return (
        len(points) >= _TREND_BARS
        and _MIN_TREND_COVERAGE_S <= coverage_s <= _MAX_TREND_COVERAGE_S
        and _max_gap(points) <= _MAX_HOURLY_GAP_S
        and age_s is not None
        and age_s <= _MAX_SOURCE_AGE_S
    )


def _metric_status(points: list[tuple[int, float]], *, expected: int = _TREND_BARS) -> dict[str, Any]:
    return {
        "bars_expected": expected,
        "bars_observed": len(points),
        "source_first_ts_s": points[0][0] / 1000.0 if points else None,
        "source_last_ts_s": points[-1][0] / 1000.0 if points else None,
        "coverage_s": _coverage(points),
        "max_gap_s": _max_gap(points),
        "source_age_s": _source_age(points),
        "complete_24h": int(_complete_hourly(points)),
    }


def _series_rows(metric: str, points: list[tuple[int, float]], *, period: str = _TREND_PERIOD) -> list[dict]:
    return [
        {"metric": metric, "period": period, "source_ts_ms": ts, "value": value}
        for ts, value in points
    ]


def _ls_stem(field: str) -> str:
    return field[:-6] if field.endswith("_ratio") else field


def summarize_ls(field: str, ratios: list[float]) -> dict[str, Any]:
    """纯数列摘要（兼容旧调用）；严格 24h 完整性在 fetch 层校验。"""
    last, first, delta = _series_ends(ratios)
    stem = _ls_stem(field)
    return {
        field: last,
        f"{field}_24h_ago": first if len(ratios) >= 2 else None,
        f"{stem}_delta_24h": delta,
        f"{stem}_min_24h": min(ratios) if ratios else None,
        f"{stem}_max_24h": max(ratios) if ratios else None,
        f"{stem}_bars_24h": float(len(ratios)) if ratios else None,
        "ls_trend_period": _TREND_PERIOD,
        "ls_trend_window_s": _TREND_WINDOW_S,
    }


def _summarize_ls_points(field: str, points: list[tuple[int, float]]) -> dict[str, Any]:
    vals = [value for _ts, value in points]
    current = vals[-1] if vals else None
    complete = _complete_hourly(points)
    first = vals[0] if complete else None
    stem = _ls_stem(field)
    out = {
        field: current,
        f"{field}_24h_ago": first,
        f"{stem}_delta_24h": current - first if current is not None and first is not None else None,
        f"{stem}_min_24h": min(vals) if complete else None,
        f"{stem}_max_24h": max(vals) if complete else None,
        f"{stem}_bars_24h": float(len(vals)) if vals else None,
        "ls_trend_period": _TREND_PERIOD,
        "ls_trend_window_s": _TREND_WINDOW_S,
    }
    return out


def summarize_oi_change(vals: list[float]) -> dict[str, Any]:
    last, first, _delta = _series_ends(vals)
    change = None
    if last is not None and first is not None and first > 0 and len(vals) >= 2:
        change = (last - first) / first
    return {
        "oi_24h_current": last,
        "oi_change_24h_ratio": change,
        "oi_24h_ago": first if len(vals) >= 2 else None,
        "oi_bars_24h": float(len(vals)),
        "oi_trend_period": _TREND_PERIOD,
        "oi_trend_window_s": _TREND_WINDOW_S,
    }


def _summarize_change_points(prefix: str, points: list[tuple[int, float]]) -> dict[str, Any]:
    vals = [value for _ts, value in points]
    current = vals[-1] if vals else None
    complete = _complete_hourly(points)
    first = vals[0] if complete else None
    change = None
    if current is not None and first is not None and first > 0:
        change = (current - first) / first
    return {
        f"{prefix}_24h_current": current,
        f"{prefix}_24h_ago": first,
        f"{prefix}_change_24h_ratio": change,
        f"{prefix}_bars_24h": float(len(vals)),
    }


def _oi_amount(row: dict) -> Optional[float]:
    info = row.get("info") or {}
    for value in (
        info.get("sumOpenInterest"), info.get("openInterest"),
        row.get("openInterestAmount"),
    ):
        parsed = _f(value)
        if parsed is not None and parsed > 0:
            return parsed
    return None


def _oi_notional(row: dict) -> Optional[float]:
    info = row.get("info") or {}
    for value in (row.get("openInterestValue"), info.get("sumOpenInterestValue")):
        parsed = _f(value)
        if parsed is not None and parsed > 0:
            return parsed
    return None


def _endpoint(exchange, endpoint: str):
    camel = "fapiDataGet" + endpoint[0].upper() + endpoint[1:]
    fn = getattr(exchange, camel, None)
    if fn is None:
        fn = getattr(exchange, "fapiPublicGet" + endpoint[0].upper() + endpoint[1:], None)
    return fn


def pool_crowd_symbols(state) -> list[str]:
    seen: list[str] = []
    for bucket in (
        getattr(state, "crash_list", None) or [],
        getattr(state, "warmup_list", None) or [],
        getattr(state, "watchlist", None) or [],
    ):
        for sym in bucket:
            symbol = str(sym or "")
            if symbol and symbol not in seen:
                seen.append(symbol)
    return seen


def _pool_source(state, symbol: str) -> str:
    if symbol in set(getattr(state, "crash_list", None) or []):
        return "crash_pool"
    if symbol in set(getattr(state, "warmup_list", None) or []):
        return "warmup_pool"
    return "watchlist"


def apply_pool_crowd_cache(snap: dict, state, symbol: str, *, now: float | None = None) -> dict:
    """纸仓只抄一批冻结摘要；没有就缺，不当 0。"""
    if not isinstance(snap, dict):
        return snap
    cache = getattr(state, "pool_crowd_cache", None) if state is not None else None
    row = cache.get(str(symbol or "")) if isinstance(cache, dict) else None
    if not isinstance(row, dict) or not row:
        for key in (
            "top_trader_account_ls_delta_24h", "oi_change_24h_ratio",
            "funding_rate_delta_24h", "ls_account_vs_position_gap",
        ):
            if snap.get(key) is None:
                miss = snap.setdefault("missing", [])
                if key not in miss:
                    miss.append(key)
        return snap
    now_s = float(now if now is not None else time.time())
    fetched = _f(row.get("crowd_fetched_ts_s"))
    snap["crowd_fetched_ts_s"] = fetched
    snap["crowd_age_s"] = max(0.0, now_s - fetched) if fetched else None
    # 这组字段必须原子替换：current / 24h_ago / delta / fetched_ts 不能跨批次拼接。
    # 即使新批次某指标失败，也应明确写 None，不能偷偷沿用旧批次的半个三元组。
    for key in _SNAP_KEYS:
        if key in ("crowd_fetched_ts_s", "crowd_age_s"):
            continue
        snap[key] = row.get(key)
    miss = snap.setdefault("missing", [])
    for key in (
        "top_trader_account_ls_delta_24h", "oi_change_24h_ratio",
        "funding_rate_delta_24h", "ls_account_vs_position_gap",
    ):
        if snap.get(key) is not None and key in miss:
            miss.remove(key)
        elif snap.get(key) is None and key not in miss:
            miss.append(key)
    return snap


async def fetch_symbol_crowd_24h(exchange, symbol: str) -> dict[str, Any]:
    """拉取严格 24h 合约结构；局部失败保留成功项并记录完整性。"""
    fetched_ts_s = time.time()
    out: dict[str, Any] = {
        "crowd_fetched_ts_s": fetched_ts_s,
        "crowd_bundle_id": f"{FEATURE_VERSION}|{symbol}|{int(fetched_ts_s * 1000)}",
        "crowd_feature_version": FEATURE_VERSION,
        "ls_trend_period": _TREND_PERIOD,
        "ls_trend_window_s": _TREND_WINDOW_S,
        "oi_trend_period": _TREND_PERIOD,
        "oi_trend_window_s": _TREND_WINDOW_S,
    }
    pair = _pair(exchange, symbol)
    series: list[dict] = []
    status: dict[str, dict] = {}
    successes: list[str] = []
    failures: list[str] = []

    async def collect_ls(field: str, endpoint: str) -> None:
        metric = field
        try:
            fn = _endpoint(exchange, endpoint)
            if fn is None:
                raise RuntimeError("endpoint_unavailable")
            rows = await fn({"symbol": pair, "period": _TREND_PERIOD, "limit": _TREND_BARS})
            points = _points(rows, lambda row: _f(row.get("longShortRatio")))
            if not points:
                raise RuntimeError("empty_response")
            out.update(_summarize_ls_points(field, points))
            status[metric] = _metric_status(points)
            series.extend(_series_rows(metric, points))
            successes.append(metric)
        except Exception as exc:
            failures.append(metric)
            log.debug("[%s] %s 24h 拉取失败: %s", symbol, field, exc)

    for field, endpoint in (
        ("top_trader_account_ls_ratio", "topLongShortAccountRatio"),
        ("top_trader_position_ls_ratio", "topLongShortPositionRatio"),
        ("global_account_ls_ratio", "globalLongShortAccountRatio"),
    ):
        await collect_ls(field, endpoint)

    acc = _f(out.get("top_trader_account_ls_ratio"))
    pos = _f(out.get("top_trader_position_ls_ratio"))
    if acc is not None and pos is not None:
        out["ls_account_vs_position_gap"] = acc - pos

    try:
        fn_oi = getattr(exchange, "fetch_open_interest_history", None)
        if fn_oi is None:
            raise RuntimeError("endpoint_unavailable")
        hist = await fn_oi(symbol, _TREND_PERIOD, None, _TREND_BARS)
        amount_points = _points(hist, _oi_amount)
        notional_points = _points(hist, _oi_notional)
        if not amount_points:
            raise RuntimeError("empty_amount")
        amount_summary = _summarize_change_points("oi", amount_points)
        out.update(amount_summary)
        out["oi_change_24h_ratio"] = amount_summary.get("oi_change_24h_ratio")
        out["oi_bars_24h"] = amount_summary.get("oi_bars_24h")
        status["oi_amount"] = _metric_status(amount_points)
        series.extend(_series_rows("oi_amount", amount_points))
        successes.append("oi_amount")
        if notional_points:
            out.update(_summarize_change_points("oi_notional", notional_points))
            status["oi_notional"] = _metric_status(notional_points)
            series.extend(_series_rows("oi_notional", notional_points))
            successes.append("oi_notional")
        else:
            failures.append("oi_notional")
    except Exception as exc:
        failures.append("oi_amount")
        log.debug("[%s] OI 24h 拉取失败: %s", symbol, exc)

    try:
        fn = _endpoint(exchange, "takerlongshortRatio")
        if fn is None:
            raise RuntimeError("endpoint_unavailable")
        rows = await fn({"symbol": pair, "period": _TREND_PERIOD, "limit": _TREND_BARS})
        buy_points = _points(rows, lambda row: _f(row.get("buyVol")))
        sell_points = _points(rows, lambda row: _f(row.get("sellVol")))
        ratio_points = _points(rows, lambda row: _f(row.get("buySellRatio")))
        if not buy_points or not sell_points:
            raise RuntimeError("empty_response")
        complete = _complete_hourly(buy_points) and _complete_hourly(sell_points)
        out["taker_buy_volume_24h"] = sum(value for _ts, value in buy_points) if complete else None
        out["taker_sell_volume_24h"] = sum(value for _ts, value in sell_points) if complete else None
        sell_total = out.get("taker_sell_volume_24h")
        buy_total = out.get("taker_buy_volume_24h")
        out["taker_buy_sell_ratio_24h"] = (
            buy_total / sell_total if buy_total is not None and sell_total and sell_total > 0 else None
        )
        out["taker_buy_sell_ratio"] = ratio_points[-1][1] if ratio_points else None
        for metric, points in (
            ("taker_buy_volume", buy_points), ("taker_sell_volume", sell_points),
            ("taker_buy_sell_ratio", ratio_points),
        ):
            status[metric] = _metric_status(points)
            series.extend(_series_rows(metric, points))
            successes.append(metric)
    except Exception as exc:
        failures.extend(["taker_buy_volume", "taker_sell_volume", "taker_buy_sell_ratio"])
        log.debug("[%s] 主动买卖 24h 拉取失败: %s", symbol, exc)

    try:
        fn = _endpoint(exchange, "basis")
        if fn is None:
            raise RuntimeError("endpoint_unavailable")
        rows = await fn({
            "pair": pair, "contractType": "PERPETUAL",
            "period": _TREND_PERIOD, "limit": _TREND_BARS,
        })
        basis_points = _points(
            rows,
            lambda row: _f(row.get("basisRate")) or (
                (_f(row.get("contractPrice")) - _f(row.get("indexPrice")))
                / _f(row.get("indexPrice"))
                if _f(row.get("contractPrice")) is not None
                and _f(row.get("indexPrice")) not in (None, 0.0)
                else None
            ),
        )
        if not basis_points:
            raise RuntimeError("empty_response")
        vals = [value for _ts, value in basis_points]
        complete = _complete_hourly(basis_points)
        out["basis_ratio"] = vals[-1]
        out["basis_ratio_24h_ago"] = vals[0] if complete else None
        out["basis_ratio_delta_24h"] = vals[-1] - vals[0] if complete else None
        status["basis_ratio"] = _metric_status(basis_points)
        series.extend(_series_rows("basis_ratio", basis_points))
        for metric, key in (
            ("basis", "basis"), ("contract_price", "contractPrice"),
            ("index_price", "indexPrice"),
        ):
            metric_points = _points(rows, lambda row, key=key: _f(row.get(key)))
            if metric_points:
                status[metric] = _metric_status(metric_points)
                series.extend(_series_rows(metric, metric_points))
        successes.append("basis_ratio")
    except Exception as exc:
        failures.append("basis_ratio")
        log.debug("[%s] 基差 24h 拉取失败: %s", symbol, exc)

    try:
        rows = None
        fn = getattr(exchange, "fetch_funding_rate_history", None)
        if fn is not None:
            rows = await fn(symbol, None, _FUNDING_FETCH_BARS)
        if not rows:
            fn = getattr(exchange, "fapiPublicGetFundingRate", None)
            if fn is not None:
                rows = await fn({"symbol": pair, "limit": _FUNDING_FETCH_BARS})
        all_funding_points = _points(
            rows,
            lambda row: _f(
                row.get("fundingRate")
                or row.get("funding_rate")
                or (row.get("info") or {}).get("fundingRate")
            ),
        )
        if not all_funding_points:
            raise RuntimeError("empty_response")
        intervals = sorted(
            (b[0] - a[0]) / 1000.0
            for a, b in zip(all_funding_points, all_funding_points[1:])
            if b[0] > a[0]
        )
        interval_s = intervals[len(intervals) // 2] if intervals else 0.0
        latest_ts = all_funding_points[-1][0]
        target_ts = latest_ts - int(_TREND_WINDOW_S * 1000)
        baseline_i = min(
            range(len(all_funding_points)),
            key=lambda i: abs(all_funding_points[i][0] - target_ts),
        )
        funding_points = all_funding_points[baseline_i:]
        expected_points = (
            int(round(_TREND_WINDOW_S / interval_s)) + 1 if interval_s > 0 else 0
        )
        funding_age_s = _source_age(funding_points)
        funding_complete = (
            interval_s > 0
            and expected_points > 1
            and len(funding_points) >= max(2, expected_points - 1)
            and 23 * 3600.0 <= _coverage(funding_points) <= 25 * 3600.0
            and _max_gap(funding_points) <= interval_s * 1.5
            and funding_age_s is not None
            and funding_age_s <= interval_s * 1.5
        )
        rates = [value for _ts, value in funding_points]
        out["funding_rate_history_current"] = rates[-1]
        out["funding_rate_24h_ago"] = rates[0] if funding_complete else None
        out["funding_rate_delta_24h"] = rates[-1] - rates[0] if funding_complete else None
        out["funding_rate_max_24h"] = max(rates) if funding_complete else None
        out["funding_interval_s"] = interval_s or None
        out["funding_expected_points_24h"] = expected_points or None
        status["funding_rate"] = {
            **_metric_status(funding_points, expected=expected_points or 1),
            "complete_24h": int(funding_complete),
            "observed_interval_s": interval_s or None,
            "expected_points_24h": expected_points or None,
        }
        period_hours = interval_s / 3600.0 if interval_s > 0 else 0.0
        period = f"{period_hours:g}h" if period_hours else "dynamic"
        series.extend(_series_rows("funding_rate", funding_points, period=period))
        successes.append("funding_rate")
    except Exception as exc:
        failures.append("funding_rate")
        log.debug("[%s] 资金费 24h 拉取失败: %s", symbol, exc)

    out["crowd_metric_status"] = status
    out["crowd_success_metrics"] = sorted(set(successes))
    out["crowd_failed_metrics"] = sorted(set(failures) - set(successes))
    out["crowd_fetch_ok"] = int(bool(successes))
    expected_metrics = {
        "top_trader_account_ls_ratio", "top_trader_position_ls_ratio",
        "global_account_ls_ratio", "oi_amount", "oi_notional",
        "taker_buy_volume", "taker_sell_volume", "taker_buy_sell_ratio",
        "basis_ratio", "funding_rate",
    }
    endpoints_complete = expected_metrics.issubset(set(successes))
    strict_complete = endpoints_complete and all(
        bool((status.get(metric) or {}).get("complete_24h"))
        for metric in expected_metrics
    )
    out["crowd_endpoints_complete"] = int(endpoints_complete)
    out["crowd_all_required_complete_24h"] = int(strict_complete)
    # 旧字段只兼容展示；语义明确等于「接口齐」，不再冒充严格 24h 完整。
    out["crowd_fetch_complete"] = out["crowd_endpoints_complete"]
    out["crowd_series"] = series
    return out


def _due_symbols(state, now: float) -> list[str]:
    cache = getattr(state, "pool_crowd_cache", None)
    if not isinstance(cache, dict):
        cache = {}
        try:
            state.pool_crowd_cache = cache
        except Exception:
            return []
    pool = pool_crowd_symbols(state)
    live = set(pool)
    for sym in list(cache):
        row = cache.get(sym)
        if sym in live:
            if isinstance(row, dict):
                row.pop("crowd_left_pool_ts_s", None)
            continue
        if not isinstance(row, dict):
            cache.pop(sym, None)
            continue
        left_ts = _f(row.get("crowd_left_pool_ts_s"))
        if left_ts is None:
            row["crowd_left_pool_ts_s"] = now
        elif now - left_ts >= _CACHE_EXIT_GRACE_S:
            cache.pop(sym, None)
    due: list[str] = []
    stale: list[str] = []
    for sym in pool:
        row = cache.get(sym)
        if not isinstance(row, dict):
            due.append(sym)
            continue
        retry_at = _f(row.get("crowd_next_retry_ts_s"))
        if retry_at is not None and now < retry_at:
            continue
        fetched = _f(row.get("crowd_fetched_ts_s"))
        if fetched is None:
            due.append(sym)
        elif now - fetched >= _REFRESH_S:
            stale.append(sym)
    return due[:_MAX_NEW_PER_CYCLE] + stale[:_MAX_STALE_PER_CYCLE]


async def _persist_pack(state, symbol: str, pack: dict, series: list[dict]) -> None:
    store = getattr(state, "research_store", None)
    if store is None or not hasattr(store, "record_pool_crowd_observation"):
        return
    summary = {key: value for key, value in pack.items() if key != "crowd_series"}
    try:
        await asyncio.to_thread(
            store.record_pool_crowd_observation,
            symbol=symbol,
            fetched_ts_s=float(pack.get("crowd_fetched_ts_s") or time.time()),
            pool_source=_pool_source(state, symbol),
            points=series,
            summary=summary,
            feature_version=FEATURE_VERSION,
        )
    except Exception as exc:
        log.debug("[%s] 24h 合约结构落库失败(忽略): %s", symbol, exc)


async def _fetch_one(exchange, symbol: str, state, sem: asyncio.Semaphore) -> None:
    async with sem:
        pack = await fetch_symbol_crowd_24h(exchange, symbol)
        series = list(pack.pop("crowd_series", []) or [])
        cache = getattr(state, "pool_crowd_cache", None)
        if not isinstance(cache, dict):
            cache = {}
            state.pool_crowd_cache = cache
        # 成功或失败的尝试都记一行；原始点仅在拿到时写入。
        await _persist_pack(state, symbol, pack, series)
        if pack.get("crowd_fetch_ok"):
            cache[symbol] = pack
            return
        # 全失败不伪装成一份新鲜快照：保留上一份成功数据，60 秒后重试。
        old = dict(cache.get(symbol) or {})
        old["crowd_attempted_ts_s"] = time.time()
        old["crowd_next_retry_ts_s"] = time.time() + _FAILED_RETRY_S
        old["crowd_last_failure_metrics"] = pack.get("crowd_failed_metrics") or []
        cache[symbol] = old


async def _run_retention(state) -> None:
    store = getattr(state, "research_store", None)
    if store is None or not hasattr(store, "delete_old_pool_crowd"):
        return
    try:
        await asyncio.to_thread(store.delete_old_pool_crowd, time.time() - _RETENTION_S, 5000)
    except Exception as exc:
        log.debug("24h 合约结构清理失败(忽略): %s", exc)


async def pool_crowd_loop(exchange, state, cfg=None) -> None:
    """预选池 ∪ 急跌池：新进立即拉，15 分钟刷新。"""
    log.info("池合约结构 24h 采集启动（25 个小时端点、研究落库、OI供持续下坠门只读）")
    last_retention_ts_s = 0.0
    while True:
        try:
            now = time.time()
            due = _due_symbols(state, now)
            if due:
                sem = asyncio.Semaphore(_MAX_CONCURRENCY)
                await asyncio.gather(
                    *(_fetch_one(exchange, symbol, state, sem) for symbol in due),
                    return_exceptions=True,
                )
            if now - last_retention_ts_s >= 3600.0:
                await _run_retention(state)
                last_retention_ts_s = now
            await asyncio.sleep(_LOOP_SLEEP_S)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("池合约结构采集异常(忽略): %s", exc)
            await asyncio.sleep(_LOOP_SLEEP_S)
