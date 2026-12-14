"""
大盘状态模块（Market Regime）——「六门合并」的核心。

把原本各自为政、一票否决、不留信息的三个 BTC 硬门（相对强度门 / grind 慢磨暂停 /
缓跌带门）合并为**单一大盘状态**：输出状态标签与连续风险分，供展示、研究记账及
既有急跌模板判断使用。本模块没有独立的评分加减或仓位乘数入口。

状态标签（label）：
  - 正常          : BTC 无明显方向
  - BTC强势        : BTC 24h ≥ regime_strong_up
  - BTC阴跌        : 温和阴跌区（缓跌带）或慢磨阴跌（多日累跌且无急跌）
  - BTC急跌踩踏     : BTC 实时/24h 急跌；原引擎据此选择既有风险模板

连续风险分（risk ∈ [0,1]）是状态描述：阴跌最高，急跌为中高值，强势/正常最低。
该数值不会由本模块直接转换为交易评分或减仓比例。

设计：纯软门，任何数据缺失/异常都 fail-open 到「正常」（绝不因大盘模块故障阻断交易）。
与旧的 market_guard 两个灾难硬熔断（BTC tick 熔断 / 全场大屠杀）完全独立、互不影响。
"""
from __future__ import annotations

import asyncio
import time

from core.config import Config
from core.state import AppState
from services.logger import get_logger

log = get_logger("regime")

BTC_SYMBOL = "BTC/USDT:USDT"
_CHECK_INTERVAL = 60  # 大盘状态刷新间隔（秒）

# 状态标签常量
NORMAL = "正常"
STRONG = "BTC强势"
GRIND = "BTC阴跌"
FLUSH = "BTC急跌踩踏"


def breadth_regime(
    breadth: dict | None,
    *,
    enabled: bool,
    enter_ratio: float,
    release_ratio: float,
    max_age_s: float,
    now: float,
) -> str:
    """收绿回合。返回 hot / hold / release / unknown / off。

    hot：严格超过 enter，进入或维持阶梯。
    hold：release 与 enter 之间，已进入的回合维持，未进入的照常。
    release：不超过 release，结束回合并清锚。
    unknown：没数或快照过期，这一笔照常且不动锚。
    """
    if not enabled:
        return "off"
    if not isinstance(breadth, dict):
        return "unknown"
    raw = breadth.get("down_ratio")
    if raw is None:
        return "unknown"
    try:
        ratio = float(raw)
    except (TypeError, ValueError):
        return "unknown"
    try:
        updated = float(breadth.get("updated") or 0.0)
    except (TypeError, ValueError):
        updated = 0.0
    if max_age_s > 0 and (updated <= 0 or (now - updated) > max_age_s):
        return "unknown"
    if ratio > float(enter_ratio):
        return "hot"
    if ratio <= float(release_ratio):
        return "release"
    return "hold"


def _opt_float(value):
    try:
        return float(value) if value is not None else None
    except (TypeError, ValueError):
        return None


def breadth_view(
    breadth: dict | None,
    ladder: dict | None,
    *,
    enabled: bool,
    enter_ratio: float,
    release_ratio: float,
    step_pct: float,
    max_age_s: float,
    now: float,
) -> dict:
    """观测台用的收绿阶梯快照。只读，不改锚，也不参与开仓判断。"""
    mode = breadth_regime(
        breadth,
        enabled=bool(enabled),
        enter_ratio=float(enter_ratio),
        release_ratio=float(release_ratio),
        max_age_s=float(max_age_s),
        now=float(now),
    )
    src = breadth if isinstance(breadth, dict) else {}
    stored = ladder if isinstance(ladder, dict) else {}
    raw_symbols = stored.get("symbols") if isinstance(stored.get("symbols"), dict) else {}
    step = float(step_pct)
    rows: list[dict] = []
    for sym, row in raw_symbols.items():
        if not isinstance(row, dict):
            continue
        anchor = _opt_float(row.get("anchor")) or 0.0
        try:
            n = int(row.get("n") or 0)
        except (TypeError, ValueError):
            n = 0
        item = {
            "symbol": str(sym),
            "anchor": anchor,
            "n": n,
            "next_price": anchor * (1.0 - step) if anchor > 0 else None,
        }
        noted = _opt_float(row.get("at"))
        if noted and noted > 0:
            item["anchored_at"] = noted
        rows.append(item)
    rows.sort(key=lambda item: item["symbol"])
    updated = _opt_float(src.get("updated"))
    age = max(0.0, float(now) - updated) if updated else None
    sample = src.get("sample_count")
    try:
        sample_count = int(sample or 0)
    except (TypeError, ValueError):
        sample_count = 0
    return {
        "enabled": bool(enabled),
        "regime": mode,
        "armed": bool(stored.get("armed")),
        "down_ratio": _opt_float(src.get("down_ratio")),
        "down_3pct_ratio": _opt_float(src.get("down_3pct_ratio")),
        "down_5pct_ratio": _opt_float(src.get("down_5pct_ratio")),
        "median_24h_pct": _opt_float(src.get("median_24h_pct")),
        "sample_count": sample_count,
        "updated": updated,
        "age_sec": round(age, 1) if age is not None else None,
        "enter_ratio": float(enter_ratio),
        "release_ratio": float(release_ratio),
        "step_pct": step,
        "max_age_s": float(max_age_s),
        "symbols": rows,
    }


def breadth_from_context_row(row: dict | None) -> dict | None:
    """把研究库里最新一行大盘上下文还原成广度快照。没有占比则返回 None。"""
    if not isinstance(row, dict):
        return None
    ratio = _opt_float(row.get("market_down_ratio"))
    if ratio is None:
        return None
    created = _opt_float(row.get("created_ts_s")) or 0.0
    age = _opt_float(row.get("market_breadth_age_s"))
    updated = created - age if age is not None and created else created
    sample = row.get("market_breadth_sample")
    try:
        sample_count = int(sample or 0)
    except (TypeError, ValueError):
        sample_count = 0
    return {
        "down_ratio": ratio,
        "down_3pct_ratio": _opt_float(row.get("market_down_3pct_ratio")),
        "down_5pct_ratio": _opt_float(row.get("market_down_5pct_ratio")),
        "median_24h_pct": _opt_float(row.get("market_median_24h_pct")),
        "sample_count": sample_count,
        "updated": updated if updated > 0 else None,
    }


def apply_breadth_ladder(
    stored: dict | None,
    *,
    symbol: str,
    price: float,
    step: float,
) -> tuple[bool, str, dict, bool]:
    """回合内的同币阶梯。返回 (允许开仓, 原因码, 新状态, 是否改了锚)。

    这一轮第一笔只记账并拒绝。之后触发价必须 <= 上一记锚 × (1-step) 才放行，
    放行后锚改成这一笔。不够低的拒绝，锚不动。不看日历日。
    """
    base = stored if isinstance(stored, dict) else {}
    raw_symbols = base.get("symbols") if isinstance(base.get("symbols"), dict) else {}
    symbols = {k: dict(v) for k, v in raw_symbols.items() if isinstance(v, dict)}
    cur = symbols.get(symbol) or {}
    try:
        anchor = float(cur.get("anchor") or 0.0)
    except (TypeError, ValueError):
        anchor = 0.0
    try:
        n = int(cur.get("n") or 0)
    except (TypeError, ValueError):
        n = 0
    noted = time.time()
    if n <= 0 or anchor <= 0:
        symbols[symbol] = {"anchor": float(price), "n": 1, "at": noted}
        return False, "breadth_first", {"armed": True, "symbols": symbols}, True
    need = anchor * (1.0 - float(step))
    if float(price) > need:
        return False, "breadth_not_lower", {"armed": True, "symbols": symbols}, False
    symbols[symbol] = {"anchor": float(price), "n": n + 1, "at": noted}
    return True, "", {"armed": True, "symbols": symbols}, True


def attach_breadth_anchor_times(view: dict | None, times: dict | None) -> dict:
    """账上没有记下时间时，用拒绝记录里的时刻补上。已有时间不覆盖。"""
    if not isinstance(view, dict):
        return {}
    symbols = view.get("symbols")
    if not isinstance(symbols, list):
        return view
    lookup = times if isinstance(times, dict) else {}
    out: list = []
    changed = False
    for row in symbols:
        if not isinstance(row, dict) or row.get("anchored_at"):
            out.append(row)
            continue
        ts = _opt_float(lookup.get(str(row.get("symbol") or "")))
        if ts is None or ts <= 0:
            out.append(row)
            continue
        nxt = dict(row)
        nxt["anchored_at"] = ts
        out.append(nxt)
        changed = True
    if not changed:
        return view
    return {**view, "symbols": out}


def quotes_from_pool_rows(*groups: object) -> dict[str, dict]:
    """从预热池、急跌池抄现价和 24h 涨跌幅。先出现的有效数字优先。"""
    out: dict[str, dict] = {}
    for rows in groups:
        if not isinstance(rows, list):
            continue
        for row in rows:
            if not isinstance(row, dict):
                continue
            sym = str(row.get("symbol") or "")
            if not sym:
                continue
            price = _opt_float(row.get("price"))
            if price is None or price <= 0:
                engine = row.get("engine") if isinstance(row.get("engine"), dict) else {}
                price = _opt_float(engine.get("price"))
            change = _opt_float(row.get("drop_24h"))
            if change is None:
                change = _opt_float(row.get("change_24h"))
            slot = out.get(sym) or {}
            if price is not None and price > 0 and not slot.get("price"):
                slot["price"] = price
            if change is not None and "change_24h" not in slot:
                slot["change_24h"] = change
            if slot:
                out[sym] = slot
    return out


def attach_breadth_quotes(view: dict | None, quotes: dict | None) -> dict:
    """给阶梯行补现价和 24h 涨跌幅。已有数字不覆盖。"""
    if not isinstance(view, dict):
        return {}
    symbols = view.get("symbols")
    if not isinstance(symbols, list):
        return view
    lookup = quotes if isinstance(quotes, dict) else {}
    out: list = []
    changed = False
    for row in symbols:
        if not isinstance(row, dict):
            out.append(row)
            continue
        quote = lookup.get(str(row.get("symbol") or ""))
        if not isinstance(quote, dict):
            out.append(row)
            continue
        price = _opt_float(quote.get("price"))
        change = _opt_float(quote.get("change_24h"))
        nxt = dict(row)
        wrote = False
        if not _opt_float(nxt.get("price")) and price is not None and price > 0:
            nxt["price"] = price
            wrote = True
        if nxt.get("change_24h") is None and change is not None:
            nxt["change_24h"] = change
            wrote = True
        out.append(nxt if wrote else row)
        changed = changed or wrote
    if not changed:
        return view
    return {**view, "symbols": out}


def compute_market_breadth(history_data: dict) -> dict:
    """全市场 24h 跌幅广度。开仓门只读 down_ratio，不在这里遍历。

    口径：history_data 是雷达覆盖的币（含被硬过滤的），不是交易所全量列表。
    pct_change_24h 是比例（-0.03 = -3%）。恰好 0.0 视为未取到数据而跳过。
    样本不足（<20 个币）时全部留 None，避免拿零星几个币当「全市场」。
    """
    out = {
        "down_ratio": None, "down_3pct_ratio": None, "down_5pct_ratio": None,
        "median_24h_pct": None, "sample_count": 0, "updated": time.time(),
    }
    pcts: list[float] = []
    for coin in (history_data or {}).values():
        try:
            val = float(getattr(coin, "pct_change_24h", 0.0) or 0.0)
        except (TypeError, ValueError):
            continue
        if val != 0.0:
            pcts.append(val)
    n = len(pcts)
    out["sample_count"] = n
    if n < 20:
        return out
    pcts.sort()
    mid = n // 2
    out["median_24h_pct"] = (
        pcts[mid] if n % 2 else 0.5 * (pcts[mid - 1] + pcts[mid])
    )
    out["down_ratio"] = sum(1 for p in pcts if p < 0) / n
    out["down_3pct_ratio"] = sum(1 for p in pcts if p <= -0.03) / n
    out["down_5pct_ratio"] = sum(1 for p in pcts if p <= -0.05) / n
    return out


def _grind_metrics(closes: list[float], lookback_h: int) -> tuple[float, float]:
    """返回 (nd, worst24)：nd=lookback 累计涨跌(负=跌)，worst24=窗口内最猛单根24h跌幅(负)。

    防未来：closes[-1] 是当前未收盘 bar，一律用 closes[-2]（最后一根已收盘）为基准。
    """
    n = len(closes)
    if n < lookback_h + 24 + 1:
        return 0.0, 0.0
    idx = n - 2
    j = idx - lookback_h
    c_now, c_then = closes[idx], closes[j]
    nd = (c_now / c_then - 1.0) if (c_then > 0 and c_now > 0) else 0.0
    worst24 = 0.0
    lo = max(24, idx - lookback_h)
    for k in range(lo, idx + 1):
        c0, c24 = closes[k], closes[k - 24]
        if c0 > 0 and c24 > 0:
            ch = c0 / c24 - 1.0
            if ch < worst24:
                worst24 = ch
    return nd, worst24


def classify_regime(cfg: Config, btc24h: float, rt_drop: float,
                    nd: float, worst24: float) -> dict:
    """纯函数：根据大盘输入算出 {label, risk, flush, btc24h}。fail-open 到正常。"""
    # 1) 急跌踩踏（最优抄底窗）：本分钟实时急跌，或 24h 深崩（去杠杆踩踏易 V 反）
    flush = (rt_drop <= -cfg.regime_flush_drop_min) or (btc24h <= -cfg.regime_decline_lo)
    if flush:
        # 深度越大 risk 越高，但封顶 0.7（是好窗口，不该把仓位砍太狠）
        risk = min(0.7, max(0.4, abs(min(btc24h, rt_drop)) / cfg.regime_decline_lo))
        return {"label": FLUSH, "risk": round(risk, 3), "flush": True, "btc24h": btc24h}

    # 2) 阴跌毒区：温和阴跌缓跌带，或慢磨阴跌（多日累跌且窗口内从没急跌投降）
    in_decline_band = (-cfg.regime_decline_lo < btc24h <= -cfg.regime_decline_hi)
    is_grind = (nd <= -cfg.regime_grind_drop) and (worst24 > -cfg.regime_grind_flush_24h)
    if in_decline_band or is_grind:
        risk = min(1.0, max(0.6, abs(btc24h) / cfg.regime_decline_lo if btc24h < 0 else 0.6))
        return {"label": GRIND, "risk": round(risk, 3), "flush": False, "btc24h": btc24h}

    # 3) 强势：BTC 明显上涨（抄底易踏空）
    if btc24h >= cfg.regime_strong_up:
        return {"label": STRONG, "risk": 0.1, "flush": False, "btc24h": btc24h}

    # 4) 正常
    risk = min(0.4, abs(btc24h) / cfg.regime_decline_lo) if btc24h < 0 else 0.05
    return {"label": NORMAL, "risk": round(risk, 3), "flush": False, "btc24h": btc24h}



def build_market_context_row(state: AppState, now: float | None = None) -> dict:
    """把当前大盘 + 拥挤度摊成一行，供时序表落库。纯读，不改 state。

    拥挤度用「此刻」的池子和持仓数，不做任何回溯；信号计数用滚动事件环，
    环里没有的时段宁可记 0 也不推断。
    """
    now = float(now if now is not None else time.time())
    breadth = getattr(state, "market_breadth", None)
    breadth = breadth if isinstance(breadth, dict) else {}
    regime = getattr(state, "market_regime", None)
    regime = regime if isinstance(regime, dict) else {}

    def _f(v):
        try:
            return float(v) if v is not None else None
        except (TypeError, ValueError):
            return None

    updated = _f(breadth.get("updated"))
    row = {
        "created_ts_s": now,
        "market_down_ratio": _f(breadth.get("down_ratio")),
        "market_down_3pct_ratio": _f(breadth.get("down_3pct_ratio")),
        "market_down_5pct_ratio": _f(breadth.get("down_5pct_ratio")),
        "market_median_24h_pct": _f(breadth.get("median_24h_pct")),
        "market_breadth_sample": _f(breadth.get("sample_count")),
        "market_breadth_age_s": max(0.0, now - updated) if updated else None,
        "market_regime_label": str(regime.get("label") or "") or None,
        "market_regime_risk": _f(regime.get("risk")),
        "market_regime_flush": int(bool(regime.get("flush"))) if regime else None,
        "btc_24h_pct": _f(getattr(state, "btc_pct_change_24h", None)),
        "btc_realtime_drop": _f(getattr(state, "btc_realtime_drop", None)),
    }
    for key, attr in (
        ("active_engine_count", "engine_states"),
        ("paper_open_count", "paper_shadow_positions"),
        ("live_open_count", "positions"),
        ("pending_open_count", "pending_open_symbols"),
    ):
        try:
            row[key] = len(getattr(state, attr, None) or {})
        except TypeError:
            row[key] = None

    events = getattr(state, "recent_signal_events", None)
    for key, window in (("signal_count_60s", 60.0), ("signal_count_300s", 300.0)):
        try:
            rows = list(events) if events is not None else []
            row[key] = sum(
                1 for e in rows
                if isinstance(e, (tuple, list)) and e and _f(e[0]) is not None
                and now - float(e[0]) <= window
            )
        except Exception:
            row[key] = None
    return row


async def market_regime_loop(exchange, state: AppState, cfg: Config,
                             notify_fn=None) -> None:
    """周期性评估 BTC 大盘状态，写入 state.market_regime。fail-open。"""
    log.info("大盘状态模块启动（相对强度/grind/缓跌带 已合并为单一状态）")
    fails = 0
    last_label = None

    while True:
        try:
            if not cfg.market_regime_enabled:
                state.market_regime = {
                    "label": NORMAL, "risk": 0.0, "flush": False,
                    "btc24h": 0.0, "updated": time.time(),
                }
                await asyncio.sleep(_CHECK_INTERVAL)
                continue

            btc24h = float(state.btc_pct_change_24h or 0.0)
            rt_drop = float(state.btc_realtime_drop or 0.0)

            # grind 指标：拉 BTC 1h K 线（低频，60s 一次可接受）
            nd = worst24 = 0.0
            try:
                lookback_h = max(48, int(cfg.regime_grind_lookback_h))
                need = lookback_h + 24 + 2
                klines = await exchange.fetch_ohlcv(BTC_SYMBOL, "1h", limit=min(need, 1000))
                closes = [float(k[4]) for k in klines if k and len(k) >= 5 and k[4]]
                nd, worst24 = _grind_metrics(closes, lookback_h)
                fails = 0
            except Exception as e:
                fails += 1
                log.debug(f"大盘状态 grind 指标拉取失败(第{fails}次，按无 grind 处理): {e}")

            regime = classify_regime(cfg, btc24h, rt_drop, nd, worst24)
            regime["updated"] = time.time()
            state.market_regime = regime

            # 广度预聚合失败只跳过本轮；开仓门读上一份新鲜快照，缺数则放过
            try:
                state.market_breadth = compute_market_breadth(state.history_data)
            except Exception as exc:
                log.debug(f"广度预聚合失败(忽略): {exc}")

            # 大盘上下文落时序表，让被拒候选也能按时间 join 到当时的大盘。
            # 整段独立 try：研究记账绝不能影响 regime 或下一轮循环。
            try:
                store = getattr(state, "research_store", None)
                if store is not None:
                    store.record_market_context(build_market_context_row(state))
            except Exception as exc:
                log.debug(f"大盘上下文记账失败(忽略): {exc}")

            if regime["label"] != last_label:
                last_label = regime["label"]
                state.evt("🌐", f"大盘状态→{regime['label']} risk={regime['risk']:.2f} BTC24h={btc24h*100:.1f}%")
                log.info(
                    f"大盘状态切换 → {regime['label']} | risk={regime['risk']:.2f} | "
                    f"BTC24h={btc24h*100:.1f}% rt={rt_drop*100:.2f}% nd={nd*100:.1f}% worst24={worst24*100:.1f}%"
                )

            await asyncio.sleep(_CHECK_INTERVAL)
        except asyncio.CancelledError:
            break
        except Exception as e:
            log.warning(f"大盘状态模块异常（fail-open 到正常）: {e}")
            state.market_regime = {
                "label": NORMAL, "risk": 0.0, "flush": False,
                "btc24h": 0.0, "updated": time.time(),
            }
            await asyncio.sleep(_CHECK_INTERVAL)
