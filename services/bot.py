"""
模块四b：Telegram 遥控中心 (Bot)
职责：异步推送交易通知，监听 /status /stop_all /resume /positions /watchlist 等指令；
常驻键盘「🧅 洋葱守护」触发与 ops/watchdog 同源的即时巡检报告
"""
from __future__ import annotations
import asyncio
import copy
import json
import os
import re
import secrets
import time
from functools import wraps
from pathlib import Path
from typing import Optional

from telegram import Update, ReplyKeyboardMarkup, KeyboardButton, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from core.config import Config
from core.manual_hold_cmd import step_notional_usdt
from core.manual_hold_registry import add_manual_hold_symbol
from core.manual_hold_view import (
    build_manual_orders_only_lines,
    build_manual_position_lines,
    fetch_symbol_open_orders,
    format_open_orders_summary,
)
from core.state import AppState
from services.logger import get_logger
from services.query_tasks import ReadOnlyQueries
from core.oms import submit_order
from core.portfolio_risk import (
    PlannedEntryRisk,
    build_portfolio_risk_snapshot,
    position_mark_to_market,
)

log = get_logger("bot")

TG_SOFT_LIMIT = 3800
MANUAL_ADD_NOTIONAL_USDT = 100.0  # 山寨默认；BTC/SPCX 见 step_notional_usdt


def remember_manual_hold(symbol: str, cfg: Config | None = None) -> str:
    """写入 extra 白名单；可选同步到当前进程 cfg，热加载不会丢掉 extra。"""
    try:
        added = add_manual_hold_symbol(symbol)
        if cfg is not None:
            from core.manual_hold_registry import (
                normalize_manual_symbol,
                parse_manual_hold_symbols,
            )
            canon = normalize_manual_symbol(symbol)
            current = parse_manual_hold_symbols(cfg.manual_hold_symbols)
            if canon and canon not in current:
                current.add(canon)
                cfg.manual_hold_symbols = ",".join(sorted(current))
    except Exception as e:
        log.error(f"[{symbol}] 手动白名单写入失败: {e}", exc_info=True)
        return (
            "单已提交，但白名单没写上。"
            "发 /positions 可能看不到这仓，止损请先到币安挂。"
        )
    if added:
        return (
            "已加入手动白名单。发 📊 持仓 可看仓、挂止损、全平。"
            "bot 不自动托管这仓。"
        )
    return "已在手动白名单。发 📊 持仓 可看仓、挂止损、全平。"


def _positions_r45_buttons(symbol: str) -> list[InlineKeyboardButton]:
    """新 /positions 列表：R45 仓只给「改手动」，不再放半仓/全仓。"""
    short = symbol.replace("/USDT:USDT", "")
    return [InlineKeyboardButton(f"改手动 {short}", callback_data=f"to_manual:{symbol}")]


def _positions_manual_action_row(
    symbol: str, *, step_u: float, trail_on: bool = False,
) -> list[InlineKeyboardButton]:
    """手动有仓：一行短按钮，币名已在正文里，不再每颗重复。追踪按当前状态只显示开或关。"""
    trail_label = "关追踪" if trail_on else "开追踪"
    trail_data = f"m_trailoff:{symbol}" if trail_on else f"m_trailon:{symbol}"
    return [
        InlineKeyboardButton(f"➕{step_u:.0f}U", callback_data=f"m_add:{symbol}"),
        InlineKeyboardButton(f"➖{step_u:.0f}U", callback_data=f"m_reduce:{symbol}"),
        InlineKeyboardButton("全平", callback_data=f"m_close:{symbol}"),
        InlineKeyboardButton("止损", callback_data=f"m_stop:{symbol}"),
        InlineKeyboardButton(trail_label, callback_data=trail_data),
    ]


# 常驻键盘文案须与 KeyboardButton / handle_button_text 分支完全一致
BTN_WATCHDOG_PATROL = "🧅 洋葱守护"
BTN_TRADE_HISTORY = "📜 仓位历史"
BTN_MANUAL_LONG = "🟢 手动做多"
BTN_RADAR_WARMUP = "🟡 查看预热池"
BTN_RADAR_CRASH = "🔴 查看急跌池"


def _lookup_radar_price(state, symbol: str) -> float:
    px = float(state.radar_prices.get(symbol, 0.0) or 0.0)
    if px > 0:
        return px
    es = state.engine_states.get(symbol)
    if es is not None and float(getattr(es, "current_price", 0.0) or 0.0) > 0:
        return float(es.current_price)
    coin = state.history_data.get(symbol)
    if coin and getattr(coin, "ohlcv", None):
        try:
            return float(coin.ohlcv[-1][4] or 0.0)
        except (IndexError, TypeError, ValueError):
            return 0.0
    return 0.0


def _format_radar_price(price: float) -> str:
    px = float(price or 0.0)
    if px <= 0:
        return "--"
    if px >= 100:
        return f"{px:.2f}"
    if px >= 1:
        return f"{px:.4f}"
    return f"{px:.6f}"


_MAIN_MENU_BUTTONS = frozenset({
    "💰 余额", "📊 持仓", BTN_WATCHDOG_PATROL, "📡 监控列表",
    "⚙️ 信号过滤", "📡 雷达扫描", "🛡 R45 风控",
    BTN_RADAR_WARMUP, BTN_RADAR_CRASH,
    "🔄 重启", "暂停", BTN_TRADE_HISTORY, "全平",
})


def _is_main_menu_button(text: str) -> bool:
    return text in _MAIN_MENU_BUTTONS or text.endswith("仓位历史")


def format_r45_position_lines(pos, cfg, *, now: float | None = None) -> list[str]:
    """R45 持仓展示行：仓位/浮盈与网页同一套真实数量×均价。"""
    short_name = pos.symbol.replace("/USDT:USDT", "")
    mark = position_mark_to_market(pos, cfg)
    pnl_pct = mark.pnl_pct * 100
    opened_at = float(getattr(pos, "opened_at", 0) or 0)
    held_min = ((now if now is not None else time.time()) - opened_at) / 60 if opened_at else 0.0
    if pos.trailing_atr_pct > 0:
        hs_pct = cfg.effective_hard_stop(pos.trailing_atr_pct)
    else:
        hs_pct = cfg.hard_stop_pct
    init_stop_price = pos.entry_price * (1 - hs_pct)
    if pos.trailing_active:
        trail_str = f"🔒 {pos.trailing_stop_price:.6f}"
    else:
        trail_str = f"⏳ 等待激活 (ATR:{pos.trailing_atr_pct*100:.1f}%)"
    score_str = (
        f" | A={getattr(pos, 'impact_score_A', 0):.1f}"
        if float(getattr(pos, "impact_score_A", 0) or 0) > 0 else ""
    )
    return [
        f"\n{short_name}",
        f"  入场: {pos.entry_price:.6f}{score_str}",
        f"  现价: {pos.current_price:.6f} | 峰值: {pos.peak_price:.6f}",
        f"  仓位: {mark.notional:.0f} USDT",
        f"  初始止损: {init_stop_price:.6f} (-{hs_pct*100:.1f}%)",
        f"  移动止损: {trail_str}",
        f"  浮盈: {pnl_pct:+.2f}% ({mark.pnl_usdt:+.2f} U)",
        f"  持仓: {held_min:.0f} 分钟",
    ]


def _manual_new_risk_rejection(state: AppState, cfg: Config, symbol: str,
                               notional_usdt: float, leverage: float) -> str:
    """手动新增风险也服从 READY、人工暂停和组合风险门。"""
    if getattr(cfg, "paper_trading_enabled", False):
        return "纸交易模式已开启，拒绝手动实盘开仓"
    if not state.startup_ready:
        return f"交易就绪门关闭，禁止新增风险: {state.readiness_reason}"
    if state.manual_entry_paused:
        return "人工入场已暂停，禁止手动新增风险"
    effective_leverage = max(1.0, float(leverage or 1))
    planned = PlannedEntryRisk(
        strategy_id="manual",
        symbol=symbol,
        margin_usdt=max(0.0, float(notional_usdt)) / effective_leverage,
        leverage=effective_leverage,
        # 手动仓不由策略自动挂止损，按整笔保证金可能损失估算。
        stop_loss_ratio=1.0 / effective_leverage,
    )
    snapshot = build_portfolio_risk_snapshot(state, cfg, planned)
    risk_data = snapshot.to_dict()
    state.portfolio_risk_snapshot = risk_data
    state.portfolio_risk_observations.append(risk_data)
    if snapshot.blocks_new_risk:
        return "组合风险门: " + ",".join(snapshot.breach_codes)
    return ""


def _main_keyboard_rows() -> list[list[KeyboardButton]]:
    """Telegram 常驻主键盘；启动推送和普通回复共用，避免两处漏按钮。"""
    return [
        [KeyboardButton("💰 余额"), KeyboardButton("📊 持仓"), KeyboardButton(BTN_MANUAL_LONG)],
        [KeyboardButton(BTN_WATCHDOG_PATROL), KeyboardButton("📡 监控列表")],
        [KeyboardButton("⚙️ 信号过滤"), KeyboardButton("📡 雷达扫描"), KeyboardButton("🛡 R45 风控")],
        [KeyboardButton("🔄 重启"), KeyboardButton("暂停"), KeyboardButton(BTN_TRADE_HISTORY)],
    ]


# ─────────────────────────────────────────────────────────────────────────────
# Telegram 调参：预设档位菜单
# 每个参数: (env_key, cfg_attr, label, type, formatter, [预设档位])
#   预设档位是 "用户视角写法"（如 "5%" / "8M" / "30"），点击即生效
# ─────────────────────────────────────────────────────────────────────────────

_FMT_PCT = lambda v: f"{float(v) * 100:.2f}%"
_FMT_X = lambda v: f"{float(v):.1f}x"
_FMT_INT = lambda v: f"{int(v)}"
_FMT_BOOL = lambda v: "✅开" if v else "❌关"
_FMT_VOL = lambda v: f"{float(v) / 1_000_000:.1f}M U" if float(v) >= 1_000_000 else f"{float(v) / 1000:.0f}K U"
_FMT_SEC = lambda v: f"{int(v)}s" if int(v) < 60 else f"{int(v) // 60}m"

# 顺序即菜单显示顺序
_HOT_PARAM_GROUPS: dict[str, list[tuple]] = {
    "filters": [
        # (env_key, cfg_attr, label, type, formatter, presets)
        ("CRASH_VOLUME_MIN",        "crash_volume_min",        "放量倍数",      float, _FMT_X,    ["15", "18", "20"]),
        ("CRASH_DEPTH_MIN",         "crash_depth_min",         "跌幅深度门槛",  float, _FMT_PCT,  ["1.5%", "1.8%", "2.0%"]),
        ("CVD_BUY_RATIO_MIN",       "cvd_buy_ratio_min",       "买盘占比门槛",  float, _FMT_PCT,  ["55%", "58%", "60%", "65%"]),
        ("DAILY_NEW_LOW_FILTER",    "daily_new_low_filter",    "日线新低过滤",  bool,  _FMT_BOOL, ["开", "关"]),
        ("DAILY_NEW_LOW_DAYS",      "daily_new_low_days",      "新低回看天数",  int,   _FMT_INT,  ["1", "2", "3", "5", "7", "9"]),
        ("DAILY_NEW_LOW_TOLERANCE", "daily_new_low_tolerance", "7日低点容差",   float, _FMT_PCT,  ["1%", "3%", "5%"]),
        ("DROP24H_ENTRY_MIN",       "drop24h_entry_min",       "24h开仓参考",   float, _FMT_PCT,  ["3%", "5%", "6%", "7%", "8%", "10%"]),
        ("LIVE_BREADTH_GATE_ENABLED", "live_breadth_gate_enabled", "收绿阶梯", bool, _FMT_BOOL, ["开", "关"]),
        ("LIVE_BREADTH_MAX_DOWN_RATIO", "live_breadth_max_down_ratio", "收绿超过才限", float, _FMT_PCT, ["65%", "70%", "75%", "80%", "85%", "90%"]),
        ("LIVE_BREADTH_RELEASE_RATIO", "live_breadth_release_ratio", "收绿回到才放", float, _FMT_PCT, ["55%", "60%", "65%", "70%"]),
        ("LIVE_BREADTH_STEP_PCT", "live_breadth_step_pct", "再低一档", float, _FMT_PCT, ["2%", "3%", "4%", "5%"]),
    ],
    "radar": [
        ("DUAL_POOL_ENABLED",   "dual_pool_enabled",   "双池雷达",       bool,  _FMT_BOOL, ["开", "关"]),
        ("WATCHLIST_SIZE",      "watchlist_size",      "监控总上限",     int,   _FMT_INT,  ["80", "100", "120"]),
        ("WARMUP_SIZE",         "warmup_size",         "预热名单",       int,   _FMT_INT,  ["60", "80", "100"]),
        ("WARMUP_DROP24H_MIN",  "warmup_drop24h_min",  "预热跌幅弱门",   float, _FMT_PCT,  ["0%", "2%", "3%"]),
        ("WARMUP_MAX_24H_GAIN", "warmup_max_24h_gain", "预热涨幅上限",   float, _FMT_PCT,  ["0%", "3%", "5%", "8%"]),
        ("WARMUP_MAX_90D_RANGE_POS", "warmup_max_90d_range_pos", "预热高位区间", float, _FMT_PCT, ["0%", "50%", "60%", "70%"]),
        ("CRASH_SIZE",          "crash_size",          "急跌名单",       int,   _FMT_INT,  ["10", "15", "20"]),
        ("CRASH_DROP_1M",       "crash_drop_1m",       "1分钟急跌",      float, _FMT_PCT,  ["1%", "1.5%", "2%", "2.5%"]),
        ("CRASH_DROP_3M",       "crash_drop_3m",       "3分钟急跌",      float, _FMT_PCT,  ["2%", "3%", "4%", "5%"]),
        ("CRASH_HOLD_SEC",      "crash_hold_sec",      "最短观察时间",   int,   _FMT_SEC,  ["10m", "15m", "20m"]),
        ("CRASH_LOW_7D_MAX_GAP", "crash_low_7d_max_gap", "急跌7日低上限", float, _FMT_PCT, ["5%", "8%", "10%", "15%"]),
        ("MIN_LISTING_DAYS",    "min_listing_days",    "上市天数门槛",   int,   _FMT_INT,  ["30", "45", "60", "90"]),
        ("MIN_VOLUME_24H",      "min_volume_24h",      "最低成交额",     float, _FMT_VOL,  ["3M", "6M", "9M", "12M", "20M"]),
    ],
    # R45 风控（仓位/止损 — 杠杆与本金只对新单；硬止损多在开仓时写入；激活线可能被已有仓下一轮读到）
    "risk": [
        ("LEVERAGE",                 "leverage",                 "杠杆 (新单)",            int,   _FMT_INT, ["5", "10", "20"]),
        ("POSITION_SIZE",            "position_size_usdt",       "单仓本金 (USDT,新单)",   float, _FMT_INT, ["2", "5", "10", "20"]),
        ("MAX_POSITIONS",            "max_positions",            "最多同时持仓",           int,   _FMT_INT, ["5", "10", "20", "30"]),
        ("HARD_STOP_PCT",            "hard_stop_pct",            "硬止损",                 float, _FMT_PCT, ["2%", "3%", "4%", "5%"]),
        ("TRAILING_ACTIVATION_PCT",  "trailing_activation_pct",  "移动止损激活",           float, _FMT_PCT, ["1%", "2%", "3%"]),
        ("TRAILING_MIN_PCT",         "trailing_min_pct",         "移动止损最小回撤",       float, _FMT_PCT, ["2%", "3%", "4%", "5%"]),
        ("DROP_CAP",                 "drop_cap",                 "24h深跌封顶",            float, _FMT_PCT, ["40%", "50%", "60%", "70%", "95%"]),
    ],
}

_GROUP_LABELS = {
    "filters": "⚙️ 信号过滤",
    "radar":   "📡 雷达扫描",
    "risk":    "🛡 R45 风控",
}
# 底部 tab 切换的固定顺序
_GROUP_ORDER = ["filters", "radar", "risk"]

_DAILY_NEW_LOW_DETAIL_KEYS = frozenset({
    "DAILY_NEW_LOW_DAYS",
    "DAILY_NEW_LOW_TOLERANCE",
})
_BREADTH_DETAIL_KEYS = frozenset({
    "LIVE_BREADTH_MAX_DOWN_RATIO",
    "LIVE_BREADTH_RELEASE_RATIO",
    "LIVE_BREADTH_STEP_PCT",
})


def _hot_param_items_for_menu(group: str, cfg: Config) -> list[tuple]:
    """菜单实际展示的热参。新低过滤关掉时不列出回看天数/容差，避免误以为还在拦单。"""
    items = list(_HOT_PARAM_GROUPS.get(group, []))
    if not bool(getattr(cfg, "daily_new_low_filter", True)):
        items = [it for it in items if it[0] not in _DAILY_NEW_LOW_DETAIL_KEYS]
    if not bool(getattr(cfg, "live_breadth_gate_enabled", True)):
        items = [it for it in items if it[0] not in _BREADTH_DETAIL_KEYS]
    return items

_HOT_PARAM_CONFIRM_KEY = "hot_param_confirm"
_HOT_PARAM_CONFIRM_TTL_S = 120.0

# 注：旧六道拦截门（慢磨/缓跌带/相对强度/广度/死亡带/时段）已下线，统一由 market_regime 大盘状态承接（v5）。


def _find_param_spec(env_key: str) -> tuple[str, tuple] | tuple[None, None]:
    key = (env_key or "").strip().upper()
    from core.config import env_family_keys
    family = {key, *env_family_keys(key)}
    for group, items in _HOT_PARAM_GROUPS.items():
        for spec in items:
            if spec[0] in family:
                return group, spec
    return None, None


def _describe_hot_param_change(
    cfg: Config, env_key: str, raw_val: str,
) -> tuple[bool, dict]:
    """解析一次热调。失败时 dict 含 error；成功时含 label/old_str/new_str/same。"""
    group, spec = _find_param_spec(env_key)
    if not spec:
        return False, {"error": f"未识别的参数: {env_key}"}
    _ek, attr, label, typ, fmt, _presets = spec
    try:
        parsed = _parse_user_input(typ, str(raw_val))
    except Exception as e:
        return False, {"error": f"取值非法: {e}"}
    try:
        candidate = copy.copy(cfg)
        setattr(candidate, attr, parsed)
        candidate._validate_hot_params()
    except (AttributeError, ValueError) as e:
        return False, {"error": f"参数校验失败: {e}"}
    old = getattr(cfg, attr, None)
    return True, {
        "group": group,
        "env_key": spec[0],
        "label": label,
        "typ": typ,
        "fmt": fmt,
        "parsed": parsed,
        "old": old,
        "old_str": _format_value(typ, old, fmt),
        "new_str": _format_value(typ, parsed, fmt),
        "same": _is_same_value(typ, parsed, old),
        "raw_val": str(raw_val),
    }


def _hot_param_confirm_text(info: dict) -> str:
    return (
        f"⚠️ 确认修改「{info['label']}」？\n"
        f"现: {info['old_str']}\n"
        f"改: {info['new_str']}\n"
        "点确认才写入，取消不改。"
    )


def _hot_param_confirm_markup(nonce: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[
        InlineKeyboardButton("✅ 确认修改", callback_data=f"psetok:{nonce}"),
        InlineKeyboardButton("❌ 取消", callback_data=f"psetno:{nonce}"),
    ]])


def _hot_param_pending_valid(pending: dict | None, nonce: str) -> bool:
    if not pending or not nonce:
        return False
    expires_ts_s = float(pending.get("expires_ts_s") or 0.0)
    if time.time() > expires_ts_s:
        return False
    stored = str(pending.get("nonce") or "")
    try:
        return secrets.compare_digest(stored, str(nonce))
    except Exception:
        return False


def stage_hot_param_confirm(
    cfg: Config,
    user_data: dict,
    env_key: str,
    raw_val: str,
    source: str,
) -> tuple[bool, str, InlineKeyboardMarkup | None]:
    """热调第一段：合法且值有变才进入确认；不写 .env。"""
    ok, info = _describe_hot_param_change(cfg, env_key, raw_val)
    if not ok:
        return False, info["error"], None
    if info["same"]:
        return True, f"{info['label']} 已是 {info['old_str']}，未改", None
    nonce = secrets.token_hex(4)
    user_data[_HOT_PARAM_CONFIRM_KEY] = {
        "nonce": nonce,
        "env_key": info["env_key"],
        "raw_val": info["raw_val"],
        "group": info["group"],
        "source": source,
        "expires_ts_s": time.time() + _HOT_PARAM_CONFIRM_TTL_S,
    }
    return True, _hot_param_confirm_text(info), _hot_param_confirm_markup(nonce)


def _parse_user_input(typ, raw: str):
    """解析用户文本输入为目标类型值，支持单位/百分号/中文开关。
    返回解析后的值；解析失败抛 ValueError。
    """
    s = raw.strip()
    if typ is bool:
        low = s.lower()
        if low in ("1", "true", "yes", "on", "开", "开启", "启用", "y", "t"):
            return True
        if low in ("0", "false", "no", "off", "关", "关闭", "禁用", "n", "f"):
            return False
        raise ValueError(f"布尔值无法识别: {raw!r}（用 true/false 或 开/关）")

    if typ is int:
        # 支持 60 / 60s / 5m / 1h / 50000 / 50K / 1M / 1.5M
        low = s.lower().replace(" ", "")
        if low.endswith("s"):
            return int(float(low[:-1]))
        if low.endswith("m") and not low.endswith("mm"):
            # 1m / 5m → 分钟。但 1M (1 million) 也用 m，一般 int 场景指分钟
            return int(float(low[:-1]) * 60)
        if low.endswith("h"):
            return int(float(low[:-1]) * 3600)
        if low.endswith("k"):
            return int(float(low[:-1]) * 1_000)
        return int(float(low))

    if typ is float:
        low = s.lower().replace(" ", "")
        if low.endswith("%"):
            return float(low[:-1]) / 100.0
        if low.endswith("k"):
            return float(low[:-1]) * 1_000
        if low.endswith("m"):
            return float(low[:-1]) * 1_000_000
        if low.endswith("u") or low.endswith("usdt"):
            # 8M U / 1000 USDT 之类
            return float(low.rstrip("usdt").rstrip("u"))
        return float(low)

    return s

_PROJECT_ROOT = Path(__file__).resolve().parents[1]
_ENV_PATH = _PROJECT_ROOT / ".env"


def _format_value(typ, val, fmt) -> str:
    """按参数类型/格式化函数显示当前值"""
    try:
        if typ is bool:
            return _FMT_BOOL(bool(val))
        return fmt(val)
    except Exception:
        return str(val)


def _is_same_value(typ, a, b) -> bool:
    """档位高亮用：按类型作宽容比较（float 用相对误差 1e-6）"""
    try:
        if typ is bool:
            return bool(a) == bool(b)
        if typ is int:
            return int(a) == int(b)
        if typ is float:
            fa, fb = float(a), float(b)
            if fa == fb:
                return True
            return abs(fa - fb) <= max(1e-9, abs(fb) * 1e-6)
        return str(a) == str(b)
    except Exception:
        return False


def _serialize_for_env(typ, val) -> str:
    """把 callback 拿到的字符串解析成 .env 写入用的形式"""
    if typ is bool:
        # 接受 "true"/"false"/"1"/"0"/True/False
        if isinstance(val, bool):
            return "true" if val else "false"
        return "true" if str(val).strip().lower() in ("1", "true", "yes", "on") else "false"
    if typ is int:
        return str(int(float(val)))
    if typ is float:
        # 避免科学计数法、避免末尾 .0 失精
        f = float(val)
        if f == int(f) and abs(f) >= 1:
            return f"{int(f)}"
        return f"{f:g}"
    return str(val)


def _update_env_file(env_path: Path, key: str, new_value: str) -> bool:
    """原地改写 .env 中 KEY=... 这一行的值。

    实际实现已抽到 core.config.update_env_kv（公共函数），
    保留本壳函数以便记录 services 侧的失败日志、不影响调用点。
    """
    from core.config import update_env_kv
    ok = update_env_kv(env_path, key, new_value)
    if not ok:
        log.error(f"_update_env_file 写入 .env 失败: key={key} value={new_value!r}")
    return ok


def _split_telegram_message(text: str, max_len: int = TG_SOFT_LIMIT) -> list[str]:
    """拆成多段，避免超过 Telegram 单条长度上限。"""
    if len(text) <= max_len:
        return [text]
    chunks: list[str] = []
    buf: list[str] = []
    n = 0
    for line in text.split("\n"):
        if len(line) > max_len:
            if buf:
                chunks.append("\n".join(buf))
                buf = []
                n = 0
            for i in range(0, len(line), max_len):
                chunks.append(line[i : i + max_len])
            continue
        add = len(line) + (1 if buf else 0)
        if n + add > max_len and buf:
            chunks.append("\n".join(buf))
            buf = [line]
            n = len(line)
        else:
            if buf:
                n += 1
            buf.append(line)
            n += len(line)
    if buf:
        chunks.append("\n".join(buf))
    return chunks


_TRADES_PATH = Path(__file__).resolve().parent.parent / "data" / "trades.jsonl"

_TRADE_HIST_PERIODS: dict[str, tuple[int, str]] = {
    "1d": (1, "1天"),
    "7d": (7, "1周"),
    "30d": (30, "1个月"),
    "90d": (90, "3个月"),
}
_TRADE_HIST_SEP = "────────────────"


def _trade_entry_price_eq(a: float, b: float) -> bool:
    if abs(a - b) < 1e-9:
        return True
    return b != 0 and abs(a / b - 1) < 1e-6


def _compact_hold_duration(seconds: float | int | None) -> str:
    """紧凑持仓时长：24m / 1h42m / 3d1h"""
    if seconds is None:
        return "-"
    s = max(0, int(seconds))
    d, rem = divmod(s, 86400)
    h, rem = divmod(rem, 3600)
    m, sec = divmod(rem, 60)
    if d:
        return f"{d}d{h}h" if h else f"{d}d"
    if h:
        return f"{h}h{m}m" if m else f"{h}h"
    if m:
        return f"{m}m"
    return f"{sec}s"


def _compact_datetime(ts: float) -> str:
    """Unix ts → MM-DD HH:MM（北京时间 UTC+8）"""
    import datetime
    tz = datetime.timezone(datetime.timedelta(hours=8))
    return datetime.datetime.fromtimestamp(ts, tz=tz).strftime("%m-%d %H:%M")



def _load_closed_trade_pairs(since_ts: float) -> list[dict]:
    """从 trades.jsonl 配对 open/stack → close，按平仓时间过滤。"""
    if not _TRADES_PATH.exists():
        return []
    try:
        rows = [json.loads(line) for line in _TRADES_PATH.read_text().splitlines() if line.strip()]
    except Exception as e:
        log.warning(f"读取 trades.jsonl 失败: {e}")
        return []

    by_sym: dict[str, list[dict]] = {}
    for row in rows:
        by_sym.setdefault(row["symbol"], []).append(row)
    for sym in by_sym:
        by_sym[sym].sort(key=lambda x: x["ts"])

    pairs: list[dict] = []
    for sym, tlist in by_sym.items():
        opens = [r for r in tlist if r.get("action") in ("open", "stack")]
        closes = [r for r in tlist if r.get("action") == "close"]
        used_close: set[int] = set()
        for o in opens:
            match = None
            for i, c in enumerate(closes):
                if i in used_close or c["ts"] < o["ts"]:
                    continue
                if _trade_entry_price_eq(c.get("entry_price", 0), o.get("entry_price", 0)):
                    match = c
                    used_close.add(i)
                    break
            if match is None or match["ts"] < since_ts:
                continue
            pairs.append({"symbol": sym, "open": o, "close": match})

    pairs.sort(key=lambda x: x["close"]["ts"], reverse=True)
    return pairs


def _trade_hist_keyboard(active: str = "1d") -> InlineKeyboardMarkup:
    row: list[InlineKeyboardButton] = []
    for key, (_, label) in _TRADE_HIST_PERIODS.items():
        prefix = "● " if key == active else ""
        row.append(InlineKeyboardButton(f"{prefix}{label}", callback_data=f"trade_hist:{key}"))
    return InlineKeyboardMarkup([row])


def _format_trade_line(item: dict, idx: int, *, idx_width: int = 0) -> str:
    o, c = item["open"], item["close"]
    short = item["symbol"].replace("/USDT:USDT", "")
    entry = float(o.get("entry_price", 0))
    exit_p = float(c.get("exit_price", 0))
    hold = c.get("hold_seconds")
    if hold is None:
        hold = int(c["ts"] - o["ts"])
    pnl_pct = float(c.get("pnl_pct", 0)) * 100
    pnl_u = float(c.get("pnl_usdt", 0))
    hold_s = _compact_hold_duration(hold)
    o_dt = _compact_datetime(o["ts"])
    c_dt = _compact_datetime(c["ts"])
    num = f"{idx:>{idx_width}}" if idx_width else str(idx)
    line1 = f"{num}. {short}  {pnl_pct:+.2f}% ({pnl_u:+.2f}U)  持{hold_s}"
    line2 = f"{o_dt} {entry:.6f} → {c_dt} {exit_p:.6f}"
    return f"{line1}\n{line2}"


def _build_trade_history_chunks(period_key: str) -> list[str]:
    """方案 A：按 Telegram 长度拆成多条，全部明细，紧凑双行格式。"""
    days, label = _TRADE_HIST_PERIODS.get(period_key, (1, "1天"))
    since_ts = time.time() - days * 86400
    pairs = _load_closed_trade_pairs(since_ts)

    if not pairs:
        return [f"📜 仓位历史 · 近{label}\n\n（该时段无已平仓位）"]

    total_pnl_u = 0.0
    wins = 0
    trade_lines: list[str] = []
    idx_width = len(str(len(pairs)))
    for idx, item in enumerate(pairs, start=1):
        c = item["close"]
        pnl_pct = float(c.get("pnl_pct", 0)) * 100
        pnl_u = float(c.get("pnl_usdt", 0))
        total_pnl_u += pnl_u
        if pnl_pct > 0:
            wins += 1
        trade_lines.append(_format_trade_line(item, idx, idx_width=idx_width))

    win_rate = wins / len(pairs) * 100 if pairs else 0
    summary = (
        f"📜 近{label} | {len(pairs)}笔 {wins}胜({win_rate:.0f}%) "
        f"合计{total_pnl_u:+.2f}U"
    )

    chunks: list[str] = []
    buf: list[str] = [summary, ""]
    buf_len = len(summary) + 1

    for i, line in enumerate(trade_lines):
        if i > 0:
            sep_add = len(_TRADE_HIST_SEP) + 1
            if buf_len + sep_add > TG_SOFT_LIMIT and len(buf) > 2:
                chunks.append("\n".join(buf).rstrip())
                page = len(chunks) + 1
                buf = [f"📜 近{label} (续 {page})", ""]
                buf_len = len(buf[0]) + 1
            buf.append(_TRADE_HIST_SEP)
            buf_len += sep_add
        add = len(line) + 1
        if buf_len + add > TG_SOFT_LIMIT and len(buf) > 2:
            chunks.append("\n".join(buf).rstrip())
            page = len(chunks) + 1
            buf = [f"📜 近{label} (续 {page})", ""]
            buf_len = len(buf[0]) + 1
        buf.append(line)
        buf_len += add

    if len(buf) > 2 or not chunks:
        chunks.append("\n".join(buf).rstrip())

    return _renumber_trade_hist_chunks(chunks, label)


def _renumber_trade_hist_chunks(chunks: list[str], label: str) -> list[str]:
    total = len(chunks)
    if total <= 1:
        return chunks
    out: list[str] = []
    for i, chunk in enumerate(chunks):
        lines = chunk.split("\n")
        if i == 0:
            # 第一块：在 summary 行末加 (1/N)
            if lines and lines[0].startswith("📜"):
                lines[0] = lines[0] + f" ({i + 1}/{total})"
        else:
            lines[0] = f"📜 近{label} (续 {i + 1}/{total})"
        out.append("\n".join(lines))
    return out


_TRADE_HIST_MSG_IDS_KEY = "trade_hist_msg_ids"


async def _delete_trade_hist_messages(bot, chat_id: int, user_data: dict) -> None:
    for mid in user_data.pop(_TRADE_HIST_MSG_IDS_KEY, []):
        try:
            await bot.delete_message(chat_id=chat_id, message_id=mid)
        except Exception:
            pass


async def _send_trade_history_messages(
    bot,
    chat_id: int,
    period_key: str,
    user_data: dict | None,
    *,
    reply_message=None,
) -> None:
    """发送仓位历史（可多段）；首段优先 reply_text，与其它键盘按钮行为一致。"""
    ud: dict = user_data if user_data is not None else {}
    await _delete_trade_hist_messages(bot, chat_id, ud)
    chunks = await asyncio.to_thread(_build_trade_history_chunks, period_key)
    kb = _trade_hist_keyboard(period_key)
    msg_ids: list[int] = []
    for i, chunk in enumerate(chunks):
        kwargs: dict = {}
        if i == len(chunks) - 1:
            kwargs["reply_markup"] = kb
        try:
            if i == 0 and reply_message is not None:
                sent = await reply_message.reply_text(chunk, **kwargs)
            else:
                sent = await bot.send_message(chat_id=chat_id, text=chunk, **kwargs)
        except Exception as e:
            log.warning(f"trade_hist 发送第 {i + 1}/{len(chunks)} 段失败: {e}")
            if i == 0:
                raise
            break
        msg_ids.append(sent.message_id)
    if user_data is not None:
        user_data[_TRADE_HIST_MSG_IDS_KEY] = msg_ids


async def _reply_text(update: Update, text: str) -> None:
    msg = update.effective_message
    if not msg:
        log.warning("Telegram: 无 effective_message，跳过回复")
        return
    for chunk in _split_telegram_message(text):
        await msg.reply_text(chunk)


# ─────────────────────────────────────────────────────────────────────────────
# 推送工具
# ─────────────────────────────────────────────────────────────────────────────

class TelegramNotifier:
    """
    轻量级通知发送器，提供 send() 方法供其他模块调用
    内部使用 asyncio 队列确保串行发送，避免 Telegram 限流
    """

    _MAX_QUEUE = 100
    _DEDUP_WINDOW = 60.0

    def __init__(self, bot_token: str, chat_id: str):
        self._token   = bot_token
        self._chat_id = chat_id
        self._app: Optional[Application] = None
        self._queue: asyncio.Queue = asyncio.Queue(maxsize=self._MAX_QUEUE)
        self._drop_notified: bool = False
        self._recent_msgs: dict[str, float] = {}

    async def send(self, text: str) -> None:
        """将消息放入发送队列；队列满时丢弃最旧消息；短时间内重复消息去重"""
        now = time.time()
        last_ts = self._recent_msgs.get(text, 0.0)
        if now - last_ts < self._DEDUP_WINDOW:
            return
        self._recent_msgs[text] = now
        if len(self._recent_msgs) > 200:
            cutoff = now - self._DEDUP_WINDOW
            self._recent_msgs = {
                k: v for k, v in self._recent_msgs.items() if v > cutoff
            }
        if self._queue.full():
            try:
                self._queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
            log.debug("Telegram 队列溢出，丢弃最旧消息")
        await self._queue.put(text)

    async def _sender_loop(self) -> None:
        """后台协程：从队列消费消息并发送"""
        while True:
            text = await self._queue.get()
            if self._app:
                try:
                    await self._app.bot.send_message(
                        chat_id    = self._chat_id,
                        text       = text,
                        parse_mode = None,
                    )
                except Exception as e:
                    log.warning(f"Telegram 发送失败: {e}")
            else:
                if not self._drop_notified:
                    log.warning("Telegram 消息丢弃：Application 尚未绑定（启动竞态）")
                    self._drop_notified = True
            await asyncio.sleep(0.5)


# ─────────────────────────────────────────────────────────────────────────────
# 指令处理器
# ─────────────────────────────────────────────────────────────────────────────

def _make_handlers(state: AppState, cfg: Config,
                   exchange, notifier: TelegramNotifier):
    """构建所有 Command Handler，并注入共享状态"""

    def _is_authorized(update: Update) -> bool:
        """只按发送者 user id 授权；群 chat id 只负责消息投递。"""
        user = update.effective_user
        if not user:
            return False
        authorized_user_id = str(getattr(cfg, "tg_user_id", "") or cfg.tg_chat_id)
        if str(user.id) == authorized_user_id:
            return True
        log.warning(f"Telegram 未授权访问: user_id={user.id} username={user.username}")
        return False

    queries = ReadOnlyQueries(state)

    def read_only_query(label):
        def decorate(handler):
            @wraps(handler)
            async def dispatch(update, ctx, *args, **kwargs):
                if not _is_authorized(update):
                    return
                async def work():
                    try:
                        await handler(update, ctx, *args, **kwargs)
                    except Exception:
                        log.exception("%s查询失败", label)
                        await _reply_text(update, f"❌ {label}查询失败，请稍后重试")
                if not queries.start(update.effective_user.id, work):
                    await _reply_text(update, "⏳ 已有查询正在处理，请稍候；其他菜单仍可使用。")
            return dispatch
        return decorate

    @read_only_query("仓位历史")
    async def query_history(update, ctx, period, reply_message=None):
        chat = getattr(update, "effective_chat", None)
        if chat is None:
            chat = getattr(getattr(getattr(update, "callback_query", None), "message", None), "chat", None)
        if chat is not None:
            await _send_trade_history_messages(ctx.bot, chat.id, period, ctx.user_data,
                                               reply_message=reply_message)

    async def cmd_status(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """/status — 返回系统当前状态快照"""
        if not _is_authorized(update):
            return
        paused   = "⏸ 是" if state.system_paused else "▶️ 否"
        uptime_s = int(state.uptime_seconds)
        h, m, s  = uptime_s // 3600, (uptime_s % 3600) // 60, uptime_s % 60

        lines = [
            f"🧅 洋葱狙击系统 状态",
            f"运行时长: {h:02d}:{m:02d}:{s:02d}",
            f"BTC 本分钟: {state.btc_realtime_drop*100:+.2f}%（只观察）",
            f"R45 暂停: {paused}",
            f"R45 监控: {len(state.watchlist)} 个 | R45 持仓: {state.position_count}/{cfg.max_positions}",
        ]
        if state.positions:
            lines.append("")
            lines.append("【R45 LONG 持仓】")
            for sym, pos in list(state.positions.items()):
                pnl = position_mark_to_market(pos, cfg).pnl_pct * 100
                lines.append(
                    f"  {sym.replace('/USDT:USDT','')} | 入场:{pos.entry_price:.6f}"
                    f" | 现价:{pos.current_price:.6f} | 浮盈:{pnl:+.2f}%"
                )
        await _reply_text(update, "\n".join(lines))

    @read_only_query("巡检")
    async def cmd_watchdog_patrol(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """常驻键盘：洋葱守护 — 同步跑一轮 build_report（与 ops/watchdog 巡检同源）"""
        if not _is_authorized(update):
            return
        msg = update.effective_message
        if not msg:
            return
        await msg.reply_text("⏳ 正在拉取洋葱守护巡检…")
        try:
            from ops.watchdog import build_report

            report = await asyncio.to_thread(lambda: build_report(0, manual=True))
        except Exception as e:
            log.exception("cmd_watchdog_patrol 失败")
            await msg.reply_text(f"❌ 洋葱守护巡检失败: {e}")
            return
        for chunk in _split_telegram_message(report):
            last_err: Exception | None = None
            for parse_mode in ("Markdown", None):
                try:
                    kwargs: dict = {}
                    if parse_mode:
                        kwargs["parse_mode"] = parse_mode
                    await msg.reply_text(chunk, **kwargs)
                    last_err = None
                    break
                except Exception as e:
                    last_err = e
                    if parse_mode:
                        log.debug(f"洋葱守护报告 Markdown 失败，降级纯文本: {e}")
                        continue
            if last_err:
                log.warning(f"洋葱守护报告发送失败: {last_err}")
                await msg.reply_text(chunk[:TG_SOFT_LIMIT])

    async def cmd_watchlist(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """/watchlist — 监控列表"""
        if not _is_authorized(update):
            return
        msg = update.effective_message
        try:
            # watchlist 是引擎的“实际监听合集”，不是第三个候选池。
            # Telegram 按来源分层展示，让用户一眼看懂每个币为什么被监听。
            wl = list(dict.fromkeys(state.watchlist))
            if not wl:
                await _reply_text(update, "监控列表为空，Scanner 可能仍在冷启动中")
                return

            sections: list[str] = []

            if wl:
                wl_set = set(wl)
                crash = [
                    sym for sym in state.crash_list
                    if sym in wl_set
                ]
                crash_set = set(crash)
                warmup = [
                    sym for sym in state.warmup_list
                    if sym in wl_set and sym not in crash_set
                ]
                pool_set = crash_set | set(warmup)
                protected = [sym for sym in wl if sym not in pool_set]

                sections.append(
                    f"📡 R45 实际监听 ({len(wl)}/{cfg.watchlist_size})\n"
                    f"组成: 预热{len(warmup)} + 急跌{len(crash)} + 保护{len(protected)} = {len(wl)}"
                )

                def _coin_snapshot(sym: str) -> str:
                    coin = state.history_data.get(sym)
                    price_text = _format_radar_price(_lookup_radar_price(state, sym))
                    if coin is None:
                        return f"价 {price_text} | 数据加载中"
                    return (
                        f"分{coin.score:.0f} | 24h {coin.pct_change_24h*100:+.1f}% "
                        f"| 价 {price_text}"
                    )

                warmup_lines = [f"🟡 预热池 ({len(warmup)}/{cfg.warmup_size})"]
                if warmup:
                    for idx, sym in enumerate(warmup, 1):
                        name = sym.replace("/USDT:USDT", "")
                        warmup_lines.append(f"{idx:>2}. {name} | {_coin_snapshot(sym)}")
                else:
                    warmup_lines.append("当前为空")
                sections.append("\n".join(warmup_lines))

                crash_lines = [f"🔴 急跌池 ({len(crash)}/{cfg.crash_size})"]
                if crash:
                    now = time.time()
                    for idx, sym in enumerate(crash, 1):
                        name = sym.replace("/USDT:USDT", "")
                        meta = state.crash_meta.get(sym, {})
                        remain = max(0, int(float(meta.get("until", 0)) - now))
                        price_text = _format_radar_price(_lookup_radar_price(state, sym))
                        crash_lines.append(
                            f"{idx:>2}. {name} | 价 {price_text} "
                            f"| 分{float(meta.get('score', 0)):.0f} "
                            f"| 1m {float(meta.get('drop_1m', 0))*100:.2f}% "
                            f"| 3m {float(meta.get('drop_3m', 0))*100:.2f}% "
                            f"| 剩{remain//60}m{remain%60:02d}s"
                        )
                else:
                    crash_lines.append("当前为空")
                sections.append("\n".join(crash_lines))

                protected_lines = [f"🛡 持仓/形态保护 ({len(protected)})"]
                if protected:
                    for idx, sym in enumerate(protected, 1):
                        name = sym.replace("/USDT:USDT", "")
                        if sym in state.positions:
                            reason = "持仓"
                        elif sym in state.pending_open_symbols:
                            reason = "开仓中"
                        else:
                            reason = "形态跟踪"
                        protected_lines.append(
                            f"{idx:>2}. {name} | {reason} | {_coin_snapshot(sym)}"
                        )
                else:
                    protected_lines.append("当前为空")
                sections.append("\n".join(protected_lines))

            text = "\n\n".join(sections)
            if msg:
                for chunk in _split_telegram_message(text):
                    for _attempt in range(2):
                        try:
                            await asyncio.wait_for(
                                msg.reply_text(chunk), timeout=35.0
                            )
                            break
                        except asyncio.TimeoutError:
                            log.warning(
                                f"cmd_watchlist: Telegram 回复超时(尝试 {_attempt+1}/2)"
                            )
                            if _attempt == 1:
                                break
                            await asyncio.sleep(2.0)
                        except Exception as e:
                            log.warning(f"cmd_watchlist: 回复失败 {e}")
                            break
                    else:
                        break
        except Exception as e:
            log.exception("cmd_watchlist 异常")
            if msg:
                try:
                    await msg.reply_text(f"❌ 监控列表查询失败: {e}")
                except Exception:
                    pass

    @read_only_query("持仓")
    async def cmd_positions(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """/positions — 详细持仓列表"""
        if not _is_authorized(update):
            return
        pos_items = list(state.positions.items())


        # 手动持仓白名单：有仓或有挂单都展示（bot 不托管）
        # 现网常见：白名单币只有限价委托、合约数量为 0 —— 仍要能查到委托
        manual_lines: list[str] = []
        # (short_name, full_symbol, has_position)
        manual_btn: list[tuple[str, str, bool]] = []
        manual_set = cfg.manual_hold_set
        if manual_set and not cfg.dry_run:
            try:
                ex_pos = await exchange.fetch_positions()
                pos_by_sym: dict[str, dict] = {}
                for p in ex_pos:
                    sym = p.get("symbol") or ""
                    if sym not in manual_set:
                        continue
                    amt = abs(float(p.get("contracts") or 0) or 0)
                    if amt <= 0:
                        continue
                    # 同币多仓时优先 LONG（手动入口目前按多头操作）
                    prev = pos_by_sym.get(sym)
                    if prev is None or (p.get("side") or "").lower() == "long":
                        pos_by_sym[sym] = p

                for sym in sorted(manual_set):
                    nm = sym.replace("/USDT:USDT", "")
                    try:
                        cond, plain = await fetch_symbol_open_orders(exchange, sym)
                    except Exception as e:
                        log.warning(f"[{sym}] 手动仓委托查询失败: {e}")
                        cond, plain = [], []
                    order_n = len(cond) + len(plain)
                    orders_summary = format_open_orders_summary(cond, plain)
                    pos = pos_by_sym.get(sym)
                    if pos is not None:
                        manual_lines += build_manual_position_lines(
                            pos, orders_summary=orders_summary,
                        )
                        manual_btn.append((nm, sym, True))
                    elif order_n > 0:
                        manual_lines += build_manual_orders_only_lines(
                            sym,
                            orders_summary=orders_summary,
                            order_count=order_n,
                        )
                        manual_btn.append((nm, sym, False))
            except Exception as e:
                log.warning(f"手动持仓查询失败: {e}")

        if not pos_items and not manual_lines:
            await _reply_text(update, "当前无持仓")
            return

        lines: list[str] = []
        # R45：新列表只给「改手动」。旧消息里的半仓/全仓回调仍保留。
        close_rows: list[list[InlineKeyboardButton]] = []
        if pos_items:
            lines.append(f"📊 R45 LONG 持仓 ({len(pos_items)} 个)")
            for sym, pos in pos_items:
                lines += format_r45_position_lines(pos, cfg)
                close_rows.append(_positions_r45_buttons(sym))
        # 手动持仓段（bot 不自动托管；下方按钮可由用户主动加仓/全平/挂止损/开追踪）
        if manual_lines:
            if lines:
                lines.append("")
            lines.append("🖐 手动持仓（bot 不自动托管；有仓或有挂单都会列出）")
            lines += manual_lines
            trail_tracks = {}
            if any(has_pos for _nm, _sym, has_pos in manual_btn):
                from core.manual_hold_risk import load_tracks
                trail_tracks = load_tracks()
            for nm, sym, has_pos in manual_btn:
                if has_pos:
                    step_u = step_notional_usdt(sym)
                    opted = bool((trail_tracks.get(sym) or {}).get("opt_in"))
                    close_rows.append(
                        _positions_manual_action_row(sym, step_u=step_u, trail_on=opted)
                    )

        msg = update.effective_message
        text_out = "\n".join(lines)
        if msg and close_rows:
            try:
                await msg.reply_text(
                    text_out,
                    reply_markup=InlineKeyboardMarkup(close_rows),
                )
                return
            except Exception as e:
                log.debug(f"持仓列表带按钮回复失败，降级纯文本: {e}")
        await _reply_text(update, text_out)

    async def cmd_stop_all(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """/stop_all — 一键全平并挂起系统"""
        if not _is_authorized(update):
            return
        await _reply_text(update, "⏳ 正在执行全平，结果与详情见随后通知...")

        from core.executor import close_all_positions
        try:
            await close_all_positions(
                exchange, state, cfg, notifier.send
            )
        except Exception as e:
            log.exception("close_all_positions 失败")
            await _reply_text(update, f"❌ 平仓过程出错: {e}")
            return
        # L2 修复：close_all_positions 内部已经按"成功 / 失败 / 全无仓"
        # 三种情况发出独立的明细通知，这里不再重复广播一条文案，
        # 避免用户看到两条不一致的消息（旧版"全部平仓成功"会盖过失败明细）。

    async def cmd_resume(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """/resume — 恢复 R45"""
        if not _is_authorized(update):
            return
        async with state.lock:
            state.system_paused = False
        log.info("R45 系统恢复运行（/resume）")
        await _reply_text(update, "▶️ R45 已恢复运行")

    # ── Telegram 调参：菜单渲染（预设档位按钮）────────────────
    def _radar_current_price(symbol: str) -> float:
        return _lookup_radar_price(state, symbol)

    def _render_radar_pool(pool: str) -> tuple[str, InlineKeyboardMarkup]:
        """雷达双池独立视图：预热看低位质量，急跌看跌速与剩余时间。"""
        if pool == "warmup":
            symbols = list(state.warmup_list)
            lines = [f"🟡 预热池  {len(symbols)}/{cfg.warmup_size}", ""]
            if not symbols:
                lines.append("当前暂无预热币。")
            for idx, symbol in enumerate(symbols, 1):
                coin = state.history_data.get(symbol)
                short = symbol.replace("/USDT:USDT", "")
                px = _radar_current_price(symbol)
                price_text = _format_radar_price(px)
                if coin is None:
                    lines.append(f"{idx}. {short} | {price_text} | 数据刷新中")
                    continue
                gap7 = ((px / coin.low_7d - 1.0) * 100.0) if px > 0 and coin.low_7d > 0 else None
                gap_text = f"+{max(0.0, gap7):.1f}%" if gap7 is not None else "--"
                lines.append(
                    f"{idx}. {short} | {price_text} | 分{coin.score:.0f} | "
                    f"24h {coin.pct_change_24h*100:+.1f}% | "
                    f"距7日低 {gap_text} | 量 {coin.vol_24h_usdt/1_000_000:.1f}M"
                )
            refresh_data = "radar_pool:warmup"
        else:
            symbols = list(state.crash_list)
            lines = [f"🔴 急跌池  {len(symbols)}/{cfg.crash_size}", ""]
            if not symbols:
                lines.append("当前暂无急跌币。")
            now = time.time()
            for idx, symbol in enumerate(symbols, 1):
                short = symbol.replace("/USDT:USDT", "")
                meta = state.crash_meta.get(symbol, {})
                remain = max(0, int(float(meta.get("until", 0)) - now))
                remain_text = f"{remain // 60}m{remain % 60:02d}s"
                price_text = _format_radar_price(_radar_current_price(symbol))
                lines.append(
                    f"{idx}. {short} | {price_text} | 分{float(meta.get('score', 0)):.0f} | "
                    f"1m {float(meta.get('drop_1m', 0))*100:.2f}% | "
                    f"3m {float(meta.get('drop_3m', 0))*100:.2f}% | "
                    f"24h {float(meta.get('drop_24h', 0))*100:+.1f}% | 剩 {remain_text}"
                )
            refresh_data = "radar_pool:crash"

        kb = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("⬅️ 雷达首页", callback_data="pmenu:radar"),
                InlineKeyboardButton("🔄 刷新", callback_data=refresh_data),
            ]
        ])
        return "\n".join(lines), kb

    def _render_param_menu(group: str) -> tuple[str, InlineKeyboardMarkup]:
        """每个参数一行档位按钮，当前值的按钮加 ● 高亮。底部 4 tab 互通。"""
        items = _hot_param_items_for_menu(group, cfg)
        title = _GROUP_LABELS.get(group, group)

        lines = [
            f"{title}",
            "点档位后需确认才写入（自定义值用 /set KEY VALUE，同样要确认）",
            "",
        ]
        if group == "radar":
            status = "正常" if state.radar_active else "未连接"
            lines.extend([
                f"状态: {status} | 全场监听: {state.radar_coin_count}",
                f"预热: {len(state.warmup_list)}/{cfg.warmup_size} | "
                f"急跌: {len(state.crash_list)}/{cfg.crash_size} | "
                f"总监控: {len(state.watchlist)}",
                f"最近捕获: {state.radar_last_alert or '暂无'}",
                "",
            ])
        rows: list[list[InlineKeyboardButton]] = []
        for env_key, attr, label, typ, fmt, presets in items:
            cur = getattr(cfg, attr, None)
            cur_str = _format_value(typ, cur, fmt)
            lines.append(f"• {label}  现: {cur_str}")
            # 一行档位按钮（每行最多 5 个，超出折行）
            buttons: list[InlineKeyboardButton] = []
            for preset in presets:
                # 标识当前值：把 preset 解析为目标类型再和 cur 对比
                try:
                    parsed_preset = _parse_user_input(typ, preset)
                    is_current = _is_same_value(typ, parsed_preset, cur)
                except Exception:
                    is_current = False
                btn_label = f"● {preset}" if is_current else preset
                buttons.append(
                    InlineKeyboardButton(btn_label, callback_data=f"pset:{env_key}:{preset}")
                )
            # 折行：短档位一行可以排 6 个，再多才换行
            for i in range(0, len(buttons), 6):
                rows.append(buttons[i:i+6])

        # 底部 tab 横排：当前组前面加 ● 高亮，其余可点切换
        tab_buttons: list[InlineKeyboardButton] = []
        for g in _GROUP_ORDER:
            label = _GROUP_LABELS.get(g, g)
            if g == group:
                # 当前组：高亮但仍可点（=刷新）
                tab_buttons.append(
                    InlineKeyboardButton(f"● {label}", callback_data=f"pmenu:{g}")
                )
            else:
                tab_buttons.append(
                    InlineKeyboardButton(label, callback_data=f"pmenu:{g}")
                )
        # 4 tab 拆 2 行 × 2 列，避免单按钮过窄看不全文字
        for i in range(0, len(tab_buttons), 2):
            rows.append(tab_buttons[i:i+2])
        rows.append([
            InlineKeyboardButton("🔄 刷新", callback_data=f"pmenu:{group}"),
        ])
        return "\n".join(lines), InlineKeyboardMarkup(rows)

    async def _apply_param_change(env_key: str, raw_value, source: str = "telegram") -> tuple[bool, str]:
        """通用参数应用入口：解析 → 写 .env → 热调。返回 (成功?, 消息)"""
        _group_of, spec = _find_param_spec(env_key)
        if not spec:
            return False, f"未识别的参数: {env_key}"
        _ek, attr, label, typ, fmt, _presets = spec
        try:
            parsed = _parse_user_input(typ, str(raw_value))
        except Exception as e:
            return False, f"取值非法: {e}"
        try:
            candidate = copy.copy(cfg)
            setattr(candidate, attr, parsed)
            candidate._validate_hot_params()
        except (AttributeError, ValueError) as e:
            return False, f"参数校验失败: {e}"
        env_value = _serialize_for_env(typ, parsed)

        old = getattr(cfg, attr, None)
        if not _update_env_file(_ENV_PATH, env_key, env_value):
            return False, ".env 写入失败"
        try:
            changes = cfg.reload_hot_params()
        except Exception as e:
            log.error(f"hot reload after pset 失败: {e}")
            changes = []
        new = getattr(cfg, attr, None)
        if changes and changes[0].startswith("⚠️"):
            return False, changes[0]
        log.warning(f"[{source}] 调参 {env_key}={env_value} ({old} → {new})")
        return True, f"{label}: {_format_value(typ, new, fmt)}"

    async def cmd_filters(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """/filters — 信号过滤参数菜单（菜单式调参）"""
        if not _is_authorized(update):
            return
        text, kb = _render_param_menu("filters")
        msg = update.effective_message
        if msg:
            await msg.reply_text(text, reply_markup=kb)

    async def cmd_radar(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """/radar — 雷达扫描参数菜单（菜单式调参）"""
        if not _is_authorized(update):
            return
        text, kb = _render_param_menu("radar")
        msg = update.effective_message
        if msg:
            await msg.reply_text(text, reply_markup=kb)

    async def cmd_risk(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """/risk — R45 风控参数菜单（杠杆/单仓本金/移动止损）"""
        if not _is_authorized(update):
            return
        text, kb = _render_param_menu("risk")
        msg = update.effective_message
        if msg:
            await msg.reply_text(text, reply_markup=kb)

    async def cmd_set(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """/set KEY VALUE — 自定义档位之外的精确值（如 /set CRASH_VOLUME_MIN 14）"""
        if not _is_authorized(update):
            return
        args = ctx.args or []
        if len(args) < 2:
            known = ", ".join(it[0] for g in _HOT_PARAM_GROUPS.values() for it in g)
            await _reply_text(
                update,
                "用法: /set KEY VALUE\n"
                "会先弹出确认，点确认才写入。\n"
                "例: /set CRASH_VOLUME_MIN 14\n"
                "例: /set CRASH_DROP_1M 1.5%\n"
                "例: /set MIN_VOLUME_24H 10M\n"
                "例: /set WATCHLIST_SIZE 60\n\n"
                f"可调参数: {known}"
            )
            return
        env_key = args[0].strip().upper()
        raw_val = " ".join(args[1:]).strip()
        ok, msg, kb = stage_hot_param_confirm(
            cfg, ctx.user_data, env_key, raw_val, source="tg-set",
        )
        if kb is None:
            await _reply_text(update, ("❌ " if not ok else "") + msg)
            return
        msg_obj = update.effective_message
        if msg_obj:
            await msg_obj.reply_text(msg, reply_markup=kb)

    @read_only_query("余额")
    async def cmd_balance(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """/balance — 查询交易所余额"""
        if not _is_authorized(update):
            return
        try:
            bal = await exchange.fetch_balance()
            usdt = bal.get("USDT", {})
            free = float(usdt.get("free", 0))
            used = float(usdt.get("used", 0))
            total = float(usdt.get("total", 0))

            unrealized = sum(
                position_mark_to_market(p, cfg).pnl_usdt
                for p in state.positions.values()
            )

            lines = [
                "💰 账户余额",
                f"总额: {total:.2f} U",
                f"可用: {free:.2f} U",
                f"占用: {used:.2f} U",
                f"未实现盈亏: {unrealized:+.2f} U",
                f"净值: {total + unrealized:.2f} U",
            ]
            await _reply_text(update, "\n".join(lines))
        except Exception as e:
            await _reply_text(update, f"❌ 余额查询失败: {e}")

    def _build_main_keyboard() -> ReplyKeyboardMarkup:
        """统一键盘：与 R45 主菜单完全一致。
        """
        return ReplyKeyboardMarkup(
            _main_keyboard_rows(), resize_keyboard=True, is_persistent=True
        )

    _PERSISTENT_KEYBOARD = _build_main_keyboard()

    async def _reply_with_keyboard(update: Update, text: str) -> None:
        msg = update.effective_message
        if msg:
            for chunk in _split_telegram_message(text):
                await msg.reply_text(chunk, reply_markup=_PERSISTENT_KEYBOARD)




    # ── Telegram 手动做多面板（只做多；BTC/SPCX 下单前固定杠杆；不改保证金模式）────────────
    def _manual_long_session(ctx: ContextTypes.DEFAULT_TYPE) -> dict:
        sess = ctx.user_data.setdefault("manual_long", {})
        if not isinstance(sess, dict):
            sess = {}
            ctx.user_data["manual_long"] = sess
        return sess

    def _manual_symbol_from_plain(raw: str) -> str:
        s = raw.strip().upper().replace(" ", "")
        s = s.replace("/", "").replace(":USDT", "")
        if not re.fullmatch(r"[A-Z0-9]{2,20}USDT", s):
            raise ValueError("币种格式应类似 BTCUSDT / SPCXUSDT")
        base = s[:-4]
        return f"{base}/USDT:USDT"

    def _manual_symbol_short(symbol: str) -> str:
        return symbol.replace("/USDT:USDT", "USDT").replace("/", "")

    def _manual_target_leverage(symbol: str) -> int | None:
        short = _manual_symbol_short(symbol)
        if short == "SPCXUSDT":
            return 75
        if short == "BTCUSDT":
            return 100
        return None

    def _manual_start_keyboard() -> InlineKeyboardMarkup:
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("BTCUSDT", callback_data="ml:sym:BTCUSDT"),
                InlineKeyboardButton("SPCXUSDT", callback_data="ml:sym:SPCXUSDT"),
            ],
            [InlineKeyboardButton("手动输入币种", callback_data="ml:sym:custom")],
            [InlineKeyboardButton("加入白名单（不买）", callback_data="ml:hold:start")],
            [InlineKeyboardButton("取消", callback_data="ml:cancel")],
        ])

    def _manual_type_keyboard() -> InlineKeyboardMarkup:
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("市价买入", callback_data="ml:type:market"),
                InlineKeyboardButton("限价买入", callback_data="ml:type:limit"),
            ],
            [InlineKeyboardButton("返回选币", callback_data="ml:back:symbol"), InlineKeyboardButton("取消", callback_data="ml:cancel")],
        ])

    def _manual_notional_keyboard() -> InlineKeyboardMarkup:
        return InlineKeyboardMarkup([
            [
                InlineKeyboardButton("100U 名义价值", callback_data="ml:notional:100"),
                InlineKeyboardButton("500U 名义价值", callback_data="ml:notional:500"),
            ],
            [InlineKeyboardButton("1000U 名义价值", callback_data="ml:notional:1000")],
            [InlineKeyboardButton("返回订单类型", callback_data="ml:back:type"), InlineKeyboardButton("取消", callback_data="ml:cancel")],
        ])

    def _manual_confirm_keyboard() -> InlineKeyboardMarkup:
        return InlineKeyboardMarkup([
            [InlineKeyboardButton("✅ 确认下多单", callback_data="ml:confirm")],
            [InlineKeyboardButton("返回名义价值", callback_data="ml:back:notional"), InlineKeyboardButton("❌ 取消", callback_data="ml:cancel")],
        ])

    def _manual_confirm_text(sess: dict, mark_price: float | None = None) -> str:
        symbol = sess.get("symbol", "-")
        order_type = sess.get("order_type", "-")
        notional = float(sess.get("notional", 0) or 0)
        price = sess.get("price")
        ref_price = float(price or mark_price or 0)
        qty = (notional / ref_price) if ref_price > 0 else 0
        typ_label = "市价" if order_type == "market" else "限价"
        target_lev = _manual_target_leverage(symbol)
        lev_line = f"杠杆: 下单前固定设置为 {target_lev}x" if target_lev else "杠杆: 沿用交易所/系统当前设置"
        lines = [
            "⚠️ 确认手动做多？",
            "",
            f"币种: {_manual_symbol_short(symbol)}",
            "方向: 做多 LONG",
            f"订单: {typ_label}",
            f"价格: {'市价' if order_type == 'market' else price}",
            f"名义价值: {notional:.0f}U",
            f"预估数量: {qty:.8f}",
            lev_line,
            "保证金模式: 沿用交易所/系统当前设置（本面板不修改）",
            "⚠️ 高杠杆：价格小幅波动就可能接近强平。" if target_lev and target_lev >= 50 else "",
            "",
            "确认后才会向 Binance 提交订单。",
        ]
        lines = [line for line in lines if line != ""]
        return "\n".join(lines)

    async def _manual_show_start(update_or_query, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        ctx.user_data["manual_long"] = {}
        text = (
            "🟢 手动做多\n\n"
            "选币下单，或点「加入白名单（不买）」把已有手动仓挂上。"
            "只支持 LONG；BTC 固定 100x，SPCX 固定 75x；保证金模式不修改。"
        )
        if hasattr(update_or_query, "edit_message_text"):
            await update_or_query.edit_message_text(text, reply_markup=_manual_start_keyboard())
        else:
            await update_or_query.effective_message.reply_text(text, reply_markup=_manual_start_keyboard())

    async def _manual_get_mark_price(symbol: str) -> float:
        ticker = await exchange.fetch_ticker(symbol)
        return float(ticker.get("last") or ticker.get("close") or ticker.get("mark") or 0)

    async def _manual_get_liq_price(symbol: str) -> str:
        from core.manual_hold_view import liquidation_price_text
        try:
            positions = await exchange.fetch_positions([symbol])
        except Exception:
            positions = await exchange.fetch_positions()
        for pos in positions or []:
            psym = pos.get("symbol") or ""
            if psym != symbol:
                continue
            contracts = abs(float(pos.get("contracts") or 0))
            info = pos.get("info") or {}
            amt = abs(float(info.get("positionAmt") or contracts or 0))
            side = (pos.get("side") or info.get("positionSide") or "").lower()
            if amt <= 0:
                continue
            if cfg.binance_hedge_mode and side not in ("long", "both", ""):
                continue
            text = liquidation_price_text(pos)
            if text != "-":
                return text
        return "-"

    async def _manual_place_long(sess: dict) -> tuple[bool, str]:
        symbol = sess["symbol"]
        order_type = sess["order_type"]
        notional = float(sess["notional"])
        target_lev = _manual_target_leverage(symbol)
        rejection = _manual_new_risk_rejection(
            state, cfg, symbol, notional, target_lev or cfg.leverage
        )
        if rejection:
            return False, rejection
        ref_price = float(sess.get("price") or await _manual_get_mark_price(symbol))
        if ref_price <= 0:
            return False, "参考价格无效，取消下单"
        try:
            await exchange.load_markets()
        except Exception:
            pass
        amount = notional / ref_price
        try:
            amount = float(exchange.amount_to_precision(symbol, amount))
        except Exception:
            pass
        if amount <= 0:
            return False, "数量精度处理后为 0，取消下单"
        lev_note = "沿用当前设置"
        if target_lev:
            try:
                await exchange.set_leverage(target_lev, symbol)
                lev_note = f"{target_lev}x"
            except Exception as e:
                log.error(f"[{symbol}] 手动做多设置杠杆失败: {e}", exc_info=True)
                return False, f"设置杠杆 {target_lev}x 失败，未下单: {e}"

        params = {"positionSide": "LONG"} if cfg.binance_hedge_mode else {}
        try:
            if order_type == "market":
                order = await submit_order(
                    exchange, symbol, "market", "buy", amount, None, params=params,
                    strategy="manual", role="manual_entry",
                    idempotency_key=f"manual:{symbol}:{sess.get('created_at') or id(sess)}",
                )
            else:
                limit_price = float(sess["price"])
                try:
                    limit_price = float(exchange.price_to_precision(symbol, limit_price))
                except Exception:
                    pass
                order = await submit_order(
                    exchange, symbol, "limit", "buy", amount, limit_price, params=params,
                    strategy="manual", role="manual_entry",
                    idempotency_key=f"manual:{symbol}:{sess.get('created_at') or id(sess)}",
                )
        except Exception as e:
            log.error(f"[{symbol}] Telegram 手动做多下单失败: {e}", exc_info=True)
            err = str(e)
            if "-4411" in err or "TradFi-Perps" in err:
                return False, "下单失败: Binance 要求先签 TradFi-Perps agreement contract fapi。请先在币安合约端完成协议确认，然后再用面板下单。"
            return False, f"下单失败: {e}"

        await asyncio.sleep(1.0)
        liq = await _manual_get_liq_price(symbol)
        order_id = order.get("id") or (order.get("info") or {}).get("orderId") or "-"
        avg = order.get("average") or order.get("price") or sess.get("price") or ref_price
        status = order.get("status") or "submitted"
        typ_label = "市价" if order_type == "market" else "限价"
        text = (
            f"✅ 手动做多已提交\n"
            f"币种: {_manual_symbol_short(symbol)}\n"
            f"订单: {typ_label} LONG\n"
            f"状态: {status}\n"
            f"订单ID: {order_id}\n"
            f"名义价值: {notional:.0f}U\n"
            f"数量: {amount}\n"
            f"参考/成交价: {float(avg):.8f}\n"
            f"强平价: {liq}\n"
            f"杠杆: {lev_note}\n"
            f"保证金模式: 沿用当前交易所设置"
        )
        text += "\n" + remember_manual_hold(symbol, cfg)
        return True, text

    async def handle_button_text(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """处理常驻键盘按钮文字"""
        if not _is_authorized(update):
            return
        text = (update.effective_message.text or "").strip()

        manual_stop = ctx.user_data.get("manual_stop")
        if isinstance(manual_stop, dict) and manual_stop.get("awaiting") == "price":
            if _is_main_menu_button(text):
                ctx.user_data.pop("manual_stop", None)
            else:
                symbol = str(manual_stop.get("symbol") or "")
                short = symbol.replace("/USDT:USDT", "")
                try:
                    if symbol not in cfg.manual_hold_set:
                        raise ValueError("该币已不在手动持仓白名单")
                    stop_price = float(text.replace(",", ""))
                    if stop_price <= 0:
                        raise ValueError("止损价必须大于 0")
                    ticker = await exchange.fetch_ticker(symbol)
                    current_price = float(
                        ticker.get("last") or ticker.get("close") or 0
                    )
                    if current_price <= 0:
                        raise ValueError("无法取得当前价格")
                    if stop_price >= current_price:
                        raise ValueError(
                            f"多头止损价必须低于现价 {current_price:.6f}"
                        )
                    from core.executor import manual_set_stop
                    ok, info = await manual_set_stop(
                        exchange, cfg, symbol, stop_price
                    )
                except Exception as e:
                    await update.effective_message.reply_text(
                        f"输入无效：{e}\n请重新输入 {short} 的止损价格，"
                        "或点击主菜单退出。"
                    )
                    return
                ctx.user_data.pop("manual_stop", None)
                tag = "✅" if ok else "❌"
                await update.effective_message.reply_text(
                    f"{tag} {short} 自定义止损：{info}"
                )
                return

        if text == BTN_MANUAL_LONG or text in ("手动做多", "/manual_long"):
            await _manual_show_start(update, ctx)
            return

        sess = ctx.user_data.get("manual_long")
        if isinstance(sess, dict) and sess.get("awaiting"):
            if _is_main_menu_button(text):
                ctx.user_data.pop("manual_long", None)
            else:
                awaiting = sess.get("awaiting")
                try:
                    if awaiting == "symbol":
                        sess["symbol"] = _manual_symbol_from_plain(text)
                        sess.pop("awaiting", None)
                        if sess.get("mode") == "hold":
                            note = remember_manual_hold(sess["symbol"], cfg)
                            ctx.user_data.pop("manual_long", None)
                            await update.effective_message.reply_text(note)
                            return
                        await update.effective_message.reply_text(
                            f"币种: {_manual_symbol_short(sess['symbol'])}\n\n选择订单类型：",
                            reply_markup=_manual_type_keyboard(),
                        )
                        return
                    if awaiting == "price":
                        price = float(text.replace(",", ""))
                        if price <= 0:
                            raise ValueError("价格必须大于 0")
                        sess["price"] = price
                        sess.pop("awaiting", None)
                        await update.effective_message.reply_text("选择名义价值：", reply_markup=_manual_notional_keyboard())
                        return
                except Exception as e:
                    await update.effective_message.reply_text(f"输入无效：{e}\n发送 /start 可退出，或重新输入。")
                    return

        if text == "💰 余额":
            await cmd_balance(update, ctx)
        elif text == "📊 持仓":
            await cmd_positions(update, ctx)
        elif text == BTN_WATCHDOG_PATROL:
            await cmd_watchdog_patrol(update, ctx)
        elif text == "📡 监控列表":
            await cmd_watchlist(update, ctx)
        elif text == "⚙️ 信号过滤":
            await cmd_filters(update, ctx)
        elif text == "📡 雷达扫描":
            await cmd_radar(update, ctx)
        elif text == BTN_RADAR_WARMUP:
            text_out, kb = _render_radar_pool("warmup")
            await update.effective_message.reply_text(text_out, reply_markup=kb)
        elif text == BTN_RADAR_CRASH:
            text_out, kb = _render_radar_pool("crash")
            await update.effective_message.reply_text(text_out, reply_markup=kb)
        elif text in ("🛡 R45 风控", "🛡 yc4 风控"):
            await cmd_risk(update, ctx)
        elif text == "🔄 重启":
            restart_nonce = secrets.token_hex(4)
            ctx.user_data["restart_confirm"] = {
                "nonce": restart_nonce,
                "expires_ts_s": time.time() + 120.0,
            }
            kb = InlineKeyboardMarkup([[
                InlineKeyboardButton(
                    "✅ 确认重启",
                    callback_data=f"confirm_restart:{restart_nonce}",
                ),
                InlineKeyboardButton("❌ 取消", callback_data="confirm_cancel"),
            ]])
            await update.effective_message.reply_text(
                "⚠️ 确认重启洋葱主进程？\n"
                "• tmux 会在约 3-5 秒内重启\n"
                "• 持仓与风控不受影响（重启后从交易所恢复）\n"
                "• 如果有 system_paused 状态，会被清除",
                reply_markup=kb,
            )
        elif text == "暂停":
            kb = InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ 确认暂停", callback_data="confirm_pause"),
                InlineKeyboardButton("❌ 取消", callback_data="confirm_cancel"),
            ]])
            await update.effective_message.reply_text(
                "⚠️ 确认暂停系统？\n"
                "会停止接新信号，已有持仓继续 trail/止损管理。",
                reply_markup=kb,
            )
        elif text == BTN_TRADE_HISTORY or text.endswith("仓位历史"):
            period = "1d"
            msg = update.effective_message
            chat = update.effective_chat
            if not msg or not chat:
                log.warning("仓位历史: 缺少 message/chat，忽略")
                return
            log.info(f"仓位历史按钮 period={period} chat={chat.id}")
            try:
                await query_history(update, ctx, period, reply_message=msg)
            except Exception as e:
                log.exception("仓位历史发送失败")
                await msg.reply_text(f"❌ 仓位历史加载失败: {e}")
        elif text == "全平":
            # 兼容旧键盘缓存；全平已移至 /stop_all
            await update.effective_message.reply_text(
                "「全平」已改为「📜 仓位历史」。\n"
                "如需一键全平，请发送 /stop_all"
            )

    async def handle_confirm_callback(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        query = update.callback_query
        if not query:
            return
        if not _is_authorized(update):
            await query.answer("无权限", show_alert=True)
            return

        data = query.data or ""

        # ── 手动做多面板：只做多，不修改杠杆/保证金模式 ───────────
        if data.startswith("ml:"):
            sess = _manual_long_session(ctx)
            parts = data.split(":")
            action = parts[1] if len(parts) > 1 else ""
            try:
                await query.answer()
            except Exception:
                pass
            if action == "cancel":
                ctx.user_data.pop("manual_long", None)
                await query.edit_message_text("已取消手动做多。")
                return
            if action == "hold":
                step = parts[2] if len(parts) > 2 else ""
                if step != "start":
                    await query.edit_message_text("未知白名单操作，已取消。")
                    ctx.user_data.pop("manual_long", None)
                    return
                sess.clear()
                sess["mode"] = "hold"
                sess["awaiting"] = "symbol"
                await query.edit_message_text(
                    "加入手动白名单（不下单）\n\n"
                    "请输入币种，例如：LABUSDT\n"
                    "加入后发 📊 持仓 可看仓、挂止损、全平。bot 不自动托管。"
                )
                return
            if action == "back":
                target = parts[2] if len(parts) > 2 else "symbol"
                if target == "symbol":
                    await _manual_show_start(query, ctx)
                elif target == "type":
                    await query.edit_message_text("选择订单类型：", reply_markup=_manual_type_keyboard())
                elif target == "notional":
                    await query.edit_message_text("选择名义价值：", reply_markup=_manual_notional_keyboard())
                return
            if action == "sym":
                raw = parts[2] if len(parts) > 2 else ""
                if raw == "custom":
                    sess.clear()
                    sess["awaiting"] = "symbol"
                    await query.edit_message_text("请输入币种，例如：BTCUSDT 或 SPCXUSDT")
                    return
                sess.clear()
                sess["symbol"] = _manual_symbol_from_plain(raw)
                if raw == "SPCXUSDT":
                    sess["order_type"] = "market"
                    sess["notional"] = 100.0
                    mark = await _manual_get_mark_price(sess["symbol"])
                    await query.edit_message_text(
                        _manual_confirm_text(sess, mark),
                        reply_markup=_manual_confirm_keyboard(),
                    )
                    return
                await query.edit_message_text(
                    f"币种: {_manual_symbol_short(sess['symbol'])}\n\n选择订单类型：",
                    reply_markup=_manual_type_keyboard(),
                )
                return
            if action == "type":
                order_type = parts[2] if len(parts) > 2 else ""
                if order_type not in ("market", "limit"):
                    await query.edit_message_text("订单类型错误，已取消。")
                    ctx.user_data.pop("manual_long", None)
                    return
                if "symbol" not in sess:
                    await _manual_show_start(query, ctx)
                    return
                sess["order_type"] = order_type
                if order_type == "limit":
                    sess["awaiting"] = "price"
                    await query.edit_message_text("请输入限价买入价格，例如：59200")
                    return
                await query.edit_message_text("选择名义价值：", reply_markup=_manual_notional_keyboard())
                return
            if action == "notional":
                if "symbol" not in sess or "order_type" not in sess:
                    await _manual_show_start(query, ctx)
                    return
                sess["notional"] = float(parts[2])
                mark = await _manual_get_mark_price(sess["symbol"])
                await query.edit_message_text(
                    _manual_confirm_text(sess, mark),
                    reply_markup=_manual_confirm_keyboard(),
                )
                return
            if action == "confirm":
                required = {"symbol", "order_type", "notional"}
                if not required.issubset(sess.keys()) or (sess.get("order_type") == "limit" and "price" not in sess):
                    await query.edit_message_text("参数不完整，已取消。")
                    ctx.user_data.pop("manual_long", None)
                    return
                await query.edit_message_text("⏳ 正在提交手动做多订单...")
                ok, msg = await _manual_place_long(sess)
                ctx.user_data.pop("manual_long", None)
                await query.message.reply_text(("✅ " if ok else "❌ ") + msg)
                return
            await query.edit_message_text("未知手动做多操作，已取消。")
            ctx.user_data.pop("manual_long", None)
            return

        # ── 仓位历史：切换 1天/1周/1月/3月 ─────────────────────
        if data.startswith("trade_hist:"):
            period = data.split(":", 1)[1]
            if period not in _TRADE_HIST_PERIODS:
                await query.answer("未知时间段", show_alert=True)
                return
            await query.answer()
            chat = query.message.chat if query.message else None
            if not chat:
                return
            try:
                await query_history(update, ctx, period)
            except Exception as e:
                log.exception(f"trade_hist 刷新失败 period={period}")
                try:
                    await query.message.reply_text(f"❌ 仓位历史刷新失败: {e}")
                except Exception:
                    pass
            return

        # ── 雷达双池名单：分别查看预热与急跌现场 ─────────────
        if data.startswith("radar_pool:"):
            pool = data.split(":", 1)[1]
            if pool not in ("warmup", "crash"):
                await query.answer("未知雷达名单", show_alert=True)
                return
            await query.answer()
            text, kb = _render_radar_pool(pool)
            try:
                await query.edit_message_text(text, reply_markup=kb)
            except Exception as e:
                log.debug(f"radar pool refresh: {e}")
            return

        # ── 调参菜单回调（pset / pmenu）────────────────────
        if data.startswith("pmenu:"):
            group = data.split(":", 1)[1]
            if group not in _HOT_PARAM_GROUPS:
                await query.answer("未知菜单", show_alert=True)
                return
            await query.answer()
            text, kb = _render_param_menu(group)
            try:
                await query.edit_message_text(text, reply_markup=kb)
            except Exception as e:
                # 内容相同会抛 "Message is not modified"，安全忽略
                log.debug(f"pmenu refresh: {e}")
            return

        # ── 调参确认：第二段才写入 .env ────────────────
        if data.startswith("psetok:"):
            nonce = data.partition(":")[2]
            pending = ctx.user_data.get(_HOT_PARAM_CONFIRM_KEY)
            if not _hot_param_pending_valid(pending, nonce):
                ctx.user_data.pop(_HOT_PARAM_CONFIRM_KEY, None)
                await query.answer("确认已失效，请重新点档位", show_alert=True)
                return
            ctx.user_data.pop(_HOT_PARAM_CONFIRM_KEY, None)
            env_key = str(pending.get("env_key") or "")
            raw_val = pending.get("raw_val")
            source = str(pending.get("source") or "tg-confirm")
            group_of = pending.get("group")
            ok, msg = await _apply_param_change(env_key, raw_val, source=source)
            toast = ("✅ " if ok else "❌ ") + msg
            try:
                await query.answer(toast[:180], show_alert=True)
            except Exception:
                pass
            if group_of in _HOT_PARAM_GROUPS:
                try:
                    text, kb = _render_param_menu(group_of)
                    await query.edit_message_text(text, reply_markup=kb)
                except Exception as e:
                    log.warning(f"psetok menu refresh: {e}")
                    try:
                        await query.message.reply_text(text, reply_markup=kb)
                    except Exception:
                        pass
            else:
                try:
                    await query.edit_message_text(("✅ " if ok else "❌ ") + msg)
                except Exception:
                    pass
            return

        if data.startswith("psetno:"):
            nonce = data.partition(":")[2]
            pending = ctx.user_data.get(_HOT_PARAM_CONFIRM_KEY)
            if not _hot_param_pending_valid(pending, nonce):
                await query.answer("确认已失效", show_alert=True)
                return
            group_of = pending.get("group")
            ctx.user_data.pop(_HOT_PARAM_CONFIRM_KEY, None)
            await query.answer("已取消")
            if group_of in _HOT_PARAM_GROUPS:
                try:
                    text, kb = _render_param_menu(group_of)
                    await query.edit_message_text(text, reply_markup=kb)
                except Exception as e:
                    log.debug(f"psetno menu refresh: {e}")
            else:
                try:
                    await query.edit_message_text("已取消，未修改")
                except Exception:
                    pass
            return

        # ── 调参：第一段只弹确认，不写 .env（pset:KEY:VALUE）──
        if data.startswith("pset:"):
            try:
                _, env_key, raw_val = data.split(":", 2)
            except ValueError:
                await query.answer("参数解析失败", show_alert=True)
                return
            ok, msg, kb = stage_hot_param_confirm(
                cfg, ctx.user_data, env_key, raw_val, source="tg-toggle",
            )
            if kb is None:
                try:
                    await query.answer(msg, show_alert=True)
                except Exception:
                    pass
                return
            await query.answer()
            try:
                await query.edit_message_text(msg, reply_markup=kb)
            except Exception as e:
                log.warning(f"pset confirm prompt: {e}")
                try:
                    await query.message.reply_text(msg, reply_markup=kb)
                except Exception as e2:
                    log.warning(f"pset confirm prompt fallback: {e2}")
            return

        # 注：旧六道拦截门的 TG 开关/一键放行 已下线（gates 由 market_regime 大盘状态自动承接，v5）。

        # ── R45 改手动：第一段只弹确认，不改仓 ──
        if data.startswith("to_manual:"):
            _, _, symbol = data.partition(":")
            if not symbol:
                await query.answer("参数错误", show_alert=True)
                return
            short = symbol.replace("/USDT:USDT", "")
            if symbol not in state.positions:
                await query.answer(f"{short} 已不在 R45 持仓中", show_alert=True)
                try:
                    await query.edit_message_reply_markup(reply_markup=None)
                except Exception:
                    pass
                return
            await query.answer()
            confirm_kb = InlineKeyboardMarkup([[
                InlineKeyboardButton(
                    f"✅ 确认改手动 {short}",
                    callback_data=f"to_manualok:{symbol}",
                ),
                InlineKeyboardButton("❌ 取消", callback_data="confirm_cancel"),
            ]])
            try:
                await query.message.reply_text(
                    f"⚠️ 确认把 {short} 从 R45 改成手动仓？\n"
                    "写入 extra 白名单后交出本地仓，R45 风控退出。\n"
                    "不撤止损、不平仓、不自动开追踪；不写 .env。",
                    reply_markup=confirm_kb,
                )
            except Exception as e:
                log.warning(f"{symbol} 改手动确认弹窗失败: {e}")
            return

        if data.startswith("to_manualok:"):
            _, _, symbol = data.partition(":")
            if not symbol:
                await query.answer("参数错误", show_alert=True)
                return
            short = symbol.replace("/USDT:USDT", "")
            await query.answer("⏳ 正在改手动…")
            try:
                await query.edit_message_text(f"⏳ {short} 正在改手动…")
            except Exception:
                pass
            try:
                from core.executor import release_r45_to_manual
                ok, info = await release_r45_to_manual(state, cfg, symbol)
            except Exception as e:
                log.exception(f"{symbol} 改手动异常")
                ok, info = False, str(e)
            tag = "✅" if ok else "❌"
            try:
                await query.edit_message_text(f"{tag} {short} 改手动：{info}")
            except Exception:
                try:
                    await query.message.reply_text(f"{tag} {short} 改手动：{info}")
                except Exception:
                    pass
            return

        # ── 持仓单笔平仓：close_half / close_full 第一段（弹确认）──
        # 第一次点击 → 弹一条新消息要求二次确认（原列表保留，不被覆盖）
        # 第二次点击 ✅ → 真正调用 close_position_manual
        # 旧消息按钮仍处理，避免卡死；新 /positions 列表已改为「改手动」。
        if data.startswith(("close_half:", "close_full:")):
            mode, _, symbol = data.partition(":")
            if not symbol:
                await query.answer("参数错误", show_alert=True)
                return
            short = symbol.replace("/USDT:USDT", "")
            ratio_is_half = (mode == "close_half")
            verb = "半仓" if ratio_is_half else "全仓"
            if symbol not in state.positions:
                await query.answer(f"{short} 已不在持仓中", show_alert=True)
                try:
                    await query.edit_message_reply_markup(reply_markup=None)
                except Exception:
                    pass
                return
            pos = state.positions[symbol]
            mark = position_mark_to_market(pos, cfg)
            notional = mark.notional
            pnl_pct = mark.pnl_pct * 100
            await query.answer()
            confirm_kb = InlineKeyboardMarkup([[
                InlineKeyboardButton(
                    f"✅ 确认{verb} {short}",
                    callback_data=f"confirm_close_{'half' if ratio_is_half else 'full'}:{symbol}",
                ),
                InlineKeyboardButton("❌ 取消", callback_data="confirm_cancel"),
            ]])
            est_amt = pos.amount * (0.5 if ratio_is_half else 1.0)
            est_usdt = notional * (0.5 if ratio_is_half else 1.0)
            try:
                await query.message.reply_text(
                    f"⚠️ 确认{verb}平仓 {short}?\n"
                    f"将平掉约 {est_amt:.4f} 张 (≈{est_usdt:.0f} USDT 名义)\n"
                    f"当前浮盈: {pnl_pct:+.2f}%",
                    reply_markup=confirm_kb,
                )
            except Exception as e:
                log.warning(f"{symbol} 平仓确认弹窗失败: {e}")
            return

        # ── 持仓单笔平仓：confirm_close_half / confirm_close_full 第二段（真正执行）──
        if data.startswith(("confirm_close_half:", "confirm_close_full:")):
            mode, _, symbol = data.partition(":")
            if not symbol:
                await query.answer("参数错误", show_alert=True)
                return
            short = symbol.replace("/USDT:USDT", "")
            ratio = 0.5 if mode == "confirm_close_half" else 1.0
            verb = "半仓" if ratio < 1 else "全仓"
            if symbol not in state.positions:
                await query.answer(f"{short} 已不在持仓中", show_alert=True)
                try:
                    await query.edit_message_text(f"❌ {short} 已不在持仓中，本次{verb}取消")
                except Exception:
                    pass
                return
            await query.answer(f"⏳ 正在{verb}…")
            # 立即把确认消息编辑为「执行中」，避免重复点击导致重复平仓
            try:
                await query.edit_message_text(f"⏳ {short} 正在{verb}平仓…")
            except Exception:
                pass
            try:
                from core.executor import close_position_manual
                ok, info = await close_position_manual(
                    exchange, state, cfg, symbol, ratio, notifier.send
                )
            except Exception as e:
                log.exception(f"{symbol} 按钮平仓异常")
                ok, info = False, str(e)
            tag = "✅" if ok else "❌"
            try:
                await query.edit_message_text(f"{tag} {short} {verb}：{info}")
            except Exception:
                # 编辑失败回退到新消息
                try:
                    await query.message.reply_text(f"{tag} {short} {verb}：{info}")
                except Exception:
                    pass
            return

        # ── 手动持仓操作：按标的固定名义加减仓 / 全平 / 设止损 ──
        # BTC/SPCX=1000U，山寨=100U；名义从标的推导，不放进 callback，避免被改大。
        if data.startswith("m_add:"):
            _, _, symbol = data.partition(":")
            short = symbol.replace("/USDT:USDT", "")
            step_u = step_notional_usdt(symbol)
            await query.answer()
            try:
                ticker = await exchange.fetch_ticker(symbol)
                price = float(ticker.get("last") or ticker.get("close") or 0)
            except Exception:
                price = 0.0
            est = (
                f"≈{step_u/price:.6f} 张 @ {price:.2f}"
                if price > 0 else "(取价失败)"
            )
            kb = InlineKeyboardMarkup([[
                InlineKeyboardButton(
                    f"✅ 确认加仓{step_u:.0f}U",
                    callback_data=f"m_addok:{symbol}",
                ),
                InlineKeyboardButton("❌ 取消", callback_data="confirm_cancel"),
            ]])
            try:
                await query.message.reply_text(
                    f"⚠️ 确认给手动仓 {short} 多头加仓？\n"
                    f"名义价值 {step_u:.0f} USDT {est}\n"
                    f"（市价买入；bot 仍不自动托管此仓）",
                    reply_markup=kb,
                )
            except Exception as e:
                log.warning(f"{symbol} 手动加仓确认弹窗失败: {e}")
            return

        if data.startswith("m_addok:"):
            _, _, symbol = data.partition(":")
            short = symbol.replace("/USDT:USDT", "")
            step_u = step_notional_usdt(symbol)
            rejection = _manual_new_risk_rejection(
                state, cfg, symbol, step_u,
                _manual_target_leverage(symbol) or cfg.leverage,
            )
            if rejection:
                await query.answer("新增风险门关闭", show_alert=True)
                try:
                    await query.edit_message_text(
                        f"❌ {short} 未加仓：{rejection}"
                    )
                except Exception:
                    pass
                return
            await query.answer("⏳ 正在加仓…")
            try:
                await query.edit_message_text(
                    f"⏳ {short} 正在加仓 {step_u:.0f}U…"
                )
            except Exception:
                pass
            try:
                from core.executor import manual_add_position
                ok, info = await manual_add_position(
                    exchange, cfg, symbol, step_u,
                    idempotency_key=f"manual-add:{symbol}:{query.id}",
                )
            except Exception as e:
                log.exception(f"{symbol} 手动加仓异常")
                ok, info = False, str(e)
            tag = "✅" if ok else "❌"
            try:
                await query.edit_message_text(f"{tag} {short} 加仓：{info}")
            except Exception:
                pass
            return

        if data.startswith("m_reduceok:"):
            _, _, symbol = data.partition(":")
            short = symbol.replace("/USDT:USDT", "")
            step_u = step_notional_usdt(symbol)
            await query.answer("⏳ 正在减仓…")
            try:
                await query.edit_message_text(
                    f"⏳ {short} 正在减仓 {step_u:.0f}U…"
                )
            except Exception:
                pass
            try:
                from core.executor import manual_close_notional
                ok, info = await manual_close_notional(
                    exchange, cfg, symbol, step_u,
                    idempotency_key=f"manual-reduce:{symbol}:{query.id}",
                )
            except Exception as e:
                log.exception(f"{symbol} 手动减仓异常")
                ok, info = False, str(e)
            tag = "✅" if ok else "❌"
            try:
                await query.edit_message_text(f"{tag} {short} 减仓：{info}")
            except Exception:
                pass
            return

        if data.startswith("m_reduce:"):
            _, _, symbol = data.partition(":")
            short = symbol.replace("/USDT:USDT", "")
            step_u = step_notional_usdt(symbol)
            await query.answer()
            try:
                ticker = await exchange.fetch_ticker(symbol)
                price = float(ticker.get("last") or ticker.get("close") or 0)
            except Exception:
                price = 0.0
            est = (
                f"≈{step_u/price:.6f} 张 @ {price:.2f}"
                if price > 0 else "(取价失败)"
            )
            kb = InlineKeyboardMarkup([[
                InlineKeyboardButton(
                    f"✅ 确认减仓{step_u:.0f}U",
                    callback_data=f"m_reduceok:{symbol}",
                ),
                InlineKeyboardButton("❌ 取消", callback_data="confirm_cancel"),
            ]])
            try:
                await query.message.reply_text(
                    f"⚠️ 确认给手动仓 {short} 减仓？\n"
                    f"名义价值 {step_u:.0f} USDT {est}\n"
                    f"（reduce-only 市价卖出；剩余不足则全平并撤止损）",
                    reply_markup=kb,
                )
            except Exception as e:
                log.warning(f"{symbol} 手动减仓确认弹窗失败: {e}")
            return

        # 平仓第一段：弹确认（全平）
        if data.startswith("m_close:"):
            _, _, symbol = data.partition(":")
            short = symbol.replace("/USDT:USDT", "")
            await query.answer()
            kb = InlineKeyboardMarkup([[
                InlineKeyboardButton("✅ 确认全平", callback_data=f"m_closeok:{symbol}"),
                InlineKeyboardButton("❌ 取消", callback_data="confirm_cancel"),
            ]])
            try:
                await query.message.reply_text(
                    f"⚠️ 确认市价全平手动仓 {short}？\n"
                    f"（reduce-only 市价卖出全部数量，并撤掉该币止损单）",
                    reply_markup=kb,
                )
            except Exception as e:
                log.warning(f"{symbol} 手动平仓确认弹窗失败: {e}")
            return

        if data.startswith("m_closeok:"):
            _, _, symbol = data.partition(":")
            short = symbol.replace("/USDT:USDT", "")
            await query.answer("⏳ 正在全平…")
            try:
                await query.edit_message_text(f"⏳ {short} 正在全平…")
            except Exception:
                pass
            try:
                from core.executor import manual_close_position
                ok, info = await manual_close_position(exchange, cfg, symbol)
            except Exception as e:
                log.exception(f"{symbol} 手动平仓异常")
                ok, info = False, str(e)
            tag = "✅" if ok else "❌"
            try:
                await query.edit_message_text(f"{tag} {short} 平仓：{info}")
            except Exception:
                pass
            return

        # ── 手动仓开/关追踪：第一段确认，第二段只改 opt_in，不下单 ──
        if data.startswith(("m_trailon:", "m_trailoff:")):
            mode, _, symbol = data.partition(":")
            if not symbol:
                await query.answer("参数错误", show_alert=True)
                return
            short = symbol.replace("/USDT:USDT", "")
            turning_on = mode == "m_trailon"
            verb = "开追踪" if turning_on else "关追踪"
            await query.answer()
            confirm_kb = InlineKeyboardMarkup([[
                InlineKeyboardButton(
                    f"✅ 确认{verb} {short}",
                    callback_data=f"m_trailok:{'on' if turning_on else 'off'}:{symbol}",
                ),
                InlineKeyboardButton("❌ 取消", callback_data="confirm_cancel"),
            ]])
            if turning_on:
                body = (
                    f"⚠️ 确认给手动仓 {short} 开追踪？\n"
                    "从入场-6%起只上移；总开关仍是 MANUAL_HOLD_TRAIL_ENABLED。\n"
                    "确认后由现有手动仓追踪挂/改止损，这里不下单。"
                )
            else:
                body = (
                    f"⚠️ 确认给手动仓 {short} 关追踪？\n"
                    "已挂止损保留，bot 不再改单、也不平半仓。"
                )
            try:
                await query.message.reply_text(body, reply_markup=confirm_kb)
            except Exception as e:
                log.warning(f"{symbol} {verb}确认弹窗失败: {e}")
            return

        if data.startswith("m_trailok:"):
            try:
                _, flag, symbol = data.split(":", 2)
            except ValueError:
                await query.answer("参数解析失败", show_alert=True)
                return
            if not symbol or flag not in ("on", "off"):
                await query.answer("参数错误", show_alert=True)
                return
            short = symbol.replace("/USDT:USDT", "")
            enabled = flag == "on"
            verb = "开追踪" if enabled else "关追踪"
            await query.answer(f"⏳ 正在{verb}…")
            try:
                await query.edit_message_text(f"⏳ {short} 正在{verb}…")
            except Exception:
                pass
            try:
                from core.manual_hold_risk import set_trail_opt_in
                set_trail_opt_in(symbol, enabled)
                if enabled:
                    info = "已开启追踪。从入场-6%重新计算，只上移；加仓止损按总仓一笔挂。"
                else:
                    info = "已关闭自动追踪。已挂止损保留，bot 不再改单、也不平半仓。"
                ok = True
            except Exception as e:
                log.exception(f"{symbol} {verb}异常")
                ok, info = False, str(e)
            tag = "✅" if ok else "❌"
            try:
                await query.edit_message_text(f"{tag} {short} {verb}：{info}")
            except Exception:
                try:
                    await query.message.reply_text(f"{tag} {short} {verb}：{info}")
                except Exception:
                    pass
            return

        # 设止损第一段：基于现价弹百分比档
        if data.startswith("m_stop:"):
            _, _, symbol = data.partition(":")
            short = symbol.replace("/USDT:USDT", "")
            await query.answer()
            try:
                ticker = await exchange.fetch_ticker(symbol)
                price = float(ticker.get("last") or ticker.get("close") or 0)
            except Exception:
                price = 0.0
            pct_row: list[InlineKeyboardButton] = []
            for pct in (0.02, 0.03, 0.05, 0.08, 0.10):
                trig = price * (1 - pct) if price > 0 else 0
                lbl = f"-{pct*100:.0f}%({trig:.0f})" if price > 0 else f"-{pct*100:.0f}%"
                pct_row.append(InlineKeyboardButton(lbl, callback_data=f"m_stopset:{pct}:{symbol}"))
            rows: list[list[InlineKeyboardButton]] = []
            for i in range(0, len(pct_row), 3):
                rows.append(pct_row[i:i+3])
            rows.append([
                InlineKeyboardButton("⌨️ 自定义价格", callback_data=f"m_stopcustom:{symbol}"),
                InlineKeyboardButton("🗑 撤止损", callback_data=f"m_stopcancel:{symbol}"),
            ])
            rows.append([
                InlineKeyboardButton("❌ 取消", callback_data="confirm_cancel"),
            ])
            try:
                await query.message.reply_text(
                    f"🛡 给手动仓 {short} 挂交易所原生止损（现价 {price:.2f}）\n"
                    f"选档（低于现价的百分比，触发即 reduce-only 市价平仓）：",
                    reply_markup=InlineKeyboardMarkup(rows),
                )
            except Exception as e:
                log.warning(f"{symbol} 手动止损档弹窗失败: {e}")
            return

        if data.startswith("m_stopcustom:"):
            _, _, symbol = data.partition(":")
            short = symbol.replace("/USDT:USDT", "")
            if symbol not in cfg.manual_hold_set:
                await query.answer("该币已不在手动持仓白名单", show_alert=True)
                return
            ctx.user_data["manual_stop"] = {
                "symbol": symbol,
                "awaiting": "price",
            }
            await query.answer()
            try:
                await query.edit_message_text(
                    f"⌨️ 请输入 {short} 的止损价格，例如：1.75\n"
                    "必须大于 0 且低于当前价格；点击主菜单可退出。"
                )
            except Exception:
                await query.message.reply_text(
                    f"⌨️ 请输入 {short} 的止损价格，例如：1.75"
                )
            return

        if data.startswith("m_stopset:"):
            # 格式 m_stopset:{pct}:{symbol}（pct 放前，避免 symbol 含冒号切歧义）
            _, _, rest = data.partition(":")
            pct_str, _, symbol = rest.partition(":")
            short = symbol.replace("/USDT:USDT", "")
            try:
                pct = float(pct_str)
            except Exception:
                await query.answer("参数错误", show_alert=True)
                return
            await query.answer("⏳ 正在挂止损…")
            try:
                ticker = await exchange.fetch_ticker(symbol)
                price = float(ticker.get("last") or ticker.get("close") or 0)
            except Exception:
                price = 0.0
            if price <= 0:
                try:
                    await query.edit_message_text(f"❌ {short} 取价失败，止损未挂")
                except Exception:
                    pass
                return
            stop_price = price * (1 - pct)
            try:
                from core.executor import manual_set_stop
                ok, info = await manual_set_stop(exchange, cfg, symbol, stop_price)
            except Exception as e:
                log.exception(f"{symbol} 手动止损异常")
                ok, info = False, str(e)
            tag = "✅" if ok else "❌"
            try:
                await query.edit_message_text(f"{tag} {short} 止损(-{pct*100:.0f}%)：{info}")
            except Exception:
                pass
            return

        if data.startswith("m_stopcancel:"):
            _, _, symbol = data.partition(":")
            short = symbol.replace("/USDT:USDT", "")
            await query.answer("⏳ 正在撤止损…")
            try:
                from core.executor import manual_cancel_stop
                ok, info = await manual_cancel_stop(exchange, cfg, symbol)
            except Exception as e:
                ok, info = False, str(e)
            tag = "✅" if ok else "❌"
            try:
                await query.edit_message_text(f"{tag} {short} 撤止损：{info}")
            except Exception:
                pass
            return

        if data == "confirm_restart":
            await query.answer("该确认按钮已过期，请重新点击“重启”", show_alert=True)
            return
        if data.startswith("confirm_restart:"):
            nonce = data.partition(":")[2]
            pending = ctx.user_data.pop("restart_confirm", None)
            expires_ts_s = float((pending or {}).get("expires_ts_s") or 0.0)
            if (
                not pending
                or not secrets.compare_digest(str(pending.get("nonce") or ""), nonce)
                or time.time() > expires_ts_s
            ):
                await query.answer("重启确认已失效，请重新点击“重启”", show_alert=True)
                return
            await query.answer("已授权一次安全重启")
            log.warning("收到 Telegram 重启确认，准备 tmux 重启")
            import subprocess
            try:
                from core.live_start_auth import grant_telegram_restart_ticket
                grant_telegram_restart_ticket()
                restart_env = os.environ.copy()
                restart_env["YC_RESTART_REASON"] = "telegram_operator"
                await query.edit_message_text(
                    "⏳ 已签发一次性重启票据，正在重启洋葱主进程...\n"
                    "成功后 Telegram Bot 会重新发送上线消息。"
                )
                # detached shell：等 2 秒让当前消息发出，然后 ./yc restart
                # 必须 detach（start_new_session），否则本进程被 kill 时子进程也会被终止
                subprocess.Popen(
                    ["bash", "-c", "sleep 2; exec ./yc restart"],
                    cwd=_PROJECT_ROOT,
                    env=restart_env,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    start_new_session=True,
                )
            except Exception as e:
                log.error(f"tmux 重启调用失败: {e}")
                await query.edit_message_text(f"❌ 重启调用失败: {e}")
            return
        elif data == "confirm_resume":
            async with state.lock:
                state.system_paused = False
            log.info("R45 系统恢复运行（Telegram 确认）")
            await query.edit_message_text("▶️ R45 已恢复运行")
        elif data == "confirm_pause":
            async with state.lock:
                state.system_paused = True
            log.info("R45 系统已暂停（Telegram 确认）")
            await query.edit_message_text(
                "⏸ R45 已暂停\n新信号将被忽略，已有持仓继续管理"
            )
        elif data == "confirm_closeall":
            await query.edit_message_text("⏳ 正在执行全部平仓...")
            from core.executor import close_all_positions
            try:
                await close_all_positions(exchange, state, cfg, notifier.send)
                await query.edit_message_text("🛑 所有持仓已平仓，系统已暂停")
            except Exception as e:
                await query.edit_message_text(f"❌ 平仓出错: {e}")
        elif data == "confirm_cancel":
            await query.edit_message_text("已取消")
        else:
            try:
                await query.answer("按钮已过期，请重新打开菜单", show_alert=True)
            except Exception:
                pass

    async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE) -> None:
        """/start — 发送欢迎消息并激活常驻键盘"""
        if not _is_authorized(update):
            return
        paused_str = "⏸ 已暂停" if state.system_paused else "▶️ 运行中"
        pos_count = state.position_count
        await _reply_with_keyboard(
            update,
            f"🧅 洋葱狙击系统\n系统: {paused_str} | 持仓: {pos_count}/{cfg.max_positions}",
        )


    return [
        CommandHandler("start",     cmd_start),
        CommandHandler("status",    cmd_status),
        CommandHandler("watchdog", cmd_watchdog_patrol),
        CommandHandler("balance",   cmd_balance),
        CommandHandler("watchlist", cmd_watchlist),
        CommandHandler("positions", cmd_positions),
        CommandHandler("stop_all",  cmd_stop_all),
        CommandHandler("resume",    cmd_resume),
        CommandHandler("filters",     cmd_filters),
        CommandHandler("radar",       cmd_radar),
        CommandHandler("risk",        cmd_risk),
        CommandHandler("set",         cmd_set),

        CallbackQueryHandler(handle_confirm_callback),
        MessageHandler(filters.TEXT & ~filters.COMMAND, handle_button_text),
    ]


# ─────────────────────────────────────────────────────────────────────────────
# Bot 主协程
# ─────────────────────────────────────────────────────────────────────────────

async def bot_loop(state: AppState, cfg: Config,
                   exchange, notifier: TelegramNotifier) -> None:
    """
    Telegram Bot 主协程：
    1. 启动消息发送队列
    2. 注册指令处理器
    3. 开始长轮询（polling）
    """
    log.info("Telegram Bot 启动...")

    # 放宽 HTTP 超时：Telegram 到境内网络常抖动，默认 5s 的 read/write 超时
    # 会频繁引发 "Timed out"，把监控列表等大消息直接发不出去
    app = (
        Application.builder()
        .token(cfg.tg_bot_token)
        .connect_timeout(15.0)
        .read_timeout(30.0)
        .write_timeout(30.0)
        .pool_timeout(20.0)
        .get_updates_connect_timeout(15.0)
        .get_updates_read_timeout(60.0)
        .build()
    )
    notifier._app = app
    notifier._drop_notified = False

    # 注册所有指令
    handlers = _make_handlers(state, cfg, exchange, notifier)
    for h in handlers:
        app.add_handler(h)

    # 启动时主动推送键盘给用户
    async def _send_startup_keyboard():
        await asyncio.sleep(3)
        try:
            keyboard = ReplyKeyboardMarkup(
                _main_keyboard_rows(), resize_keyboard=True, is_persistent=True
            )
            await app.bot.send_message(
                chat_id=cfg.tg_chat_id,
                text=(
                    f"🧅 洋葱系统已上线\n"
                    f"R45 持仓: {state.position_count}/{cfg.max_positions}"
                ),
                reply_markup=keyboard,
            )
        except Exception as e:
            log.warning(f"启动键盘推送失败: {e}")

    # 并发运行：消息发送队列 + Bot 长轮询 + 启动推送
    await asyncio.gather(
        notifier._sender_loop(),
        _run_polling(app),
        _send_startup_keyboard(),
    )


async def _run_polling(app: "Application") -> None:
    """在 asyncio 事件循环中运行 Bot 长轮询"""
    await app.initialize()
    await app.start()
    await app.updater.start_polling(
        allowed_updates=["message", "callback_query"],
        drop_pending_updates=True,
    )
    log.info("Telegram Bot 长轮询已启动")

    # 持续运行直到协程被取消
    try:
        while True:
            await asyncio.sleep(60)
    except asyncio.CancelledError:
        pass
    finally:
        await app.updater.stop()
        await app.stop()
        await app.shutdown()
