"""
模块四a：Rich 终端动态仪表盘 (TUI) — R45 版
职责：以 2Hz 频率渲染实时监控面板，展示监控列表、持仓状态、实时成交、R45 风控仪表、P&L 统计
布局：
  ┌──────────────────────── Header (3) ──────────────────────────┐
  ├────────── Watchlist (ratio 2) ──────────────────────────────┤
  ├─── Events (ratio 2) ────┬── Orderbook + Trades (ratio 2) ──┤
  ├─── Positions (ratio 1) ─┼── P&L + Risk (ratio 1) ──────────┤
  └─────────────────────────────────────────────────────────────┘
"""
from __future__ import annotations
import asyncio
import os
import sys
import time

from rich.console import Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text
from rich import box

from core.config import Config
from services.logger import get_logger
from core.models import EngineStatus
from core.state import AppState

log = get_logger("tui")

SPINNER = "⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏"
_frame = 0

STATUS_PRIORITY = {
    EngineStatus.CONFIRMED:  4,
    EngineStatus.RIGHT_FOOT: 3,
    EngineStatus.LEFT_FOOT:  2,
    EngineStatus.IDLE:       1,
}

_SPARKLINE_CHARS = "▁▂▃▄▅▆▇█"


def _sparkline(values: list[float], width: int = 30) -> Text:
    if not values:
        return Text("—" * min(width, 10), style="dim")
    recent = values[-width:]
    mn, mx = min(recent), max(recent)
    rng = mx - mn if mx != mn else 1e-9
    text = Text()
    for v in recent:
        idx = int((v - mn) / rng * (len(_SPARKLINE_CHARS) - 1))
        idx = max(0, min(len(_SPARKLINE_CHARS) - 1, idx))
        style = "bright_red" if v < -0.003 else ("yellow" if v < -0.001 else "bright_green")
        text.append(_SPARKLINE_CHARS[idx], style=style)
    return text


def _pnl_bar(pct: float, width: int = 16) -> Text:
    clamped = max(-5.0, min(5.0, pct * 100))
    mid = width // 2
    text = Text()
    if clamped >= 0:
        fill = int(clamped / 5.0 * mid)
        text.append("░" * mid, style="dim")
        text.append("█" * fill, style="bright_green")
        text.append("░" * (mid - fill), style="dim")
    else:
        fill = int(abs(clamped) / 5.0 * mid)
        text.append("░" * (mid - fill), style="dim")
        text.append("█" * fill, style="bright_red")
        text.append("░" * mid, style="dim")
    return text


def _price_ruler(stop: float, entry: float, current: float, width: int = 24) -> Text:
    if entry <= 0 or stop <= 0:
        return Text("—", style="dim")
    lo = stop * 0.998
    hi = max(current, entry) * 1.002
    rng = hi - lo if hi > lo else 1e-9

    def pos(p: float) -> int:
        return max(0, min(width - 1, int((p - lo) / rng * (width - 1))))

    line = [" "] * width
    stop_i = pos(stop)
    entry_i = pos(entry)
    cur_i = pos(current)

    for i in range(min(stop_i, entry_i), max(stop_i, entry_i) + 1):
        if 0 <= i < width:
            line[i] = "─"
    if 0 <= stop_i < width:
        line[stop_i] = "●"
    if 0 <= entry_i < width:
        line[entry_i] = "◆"
    if 0 <= cur_i < width:
        line[cur_i] = "▲"

    text = Text()
    for ch in line:
        if ch == "●":
            text.append(ch, style="bright_red")
        elif ch == "◆":
            text.append(ch, style="cyan")
        elif ch == "▲":
            text.append(ch, style="bright_green" if current >= entry else "bright_red")
        elif ch == "─":
            text.append(ch, style="dim")
        else:
            text.append(ch)
    return text


# ─────────────────────────────────────────────────────────────────────────────
# Header
# ─────────────────────────────────────────────────────────────────────────────

def _build_header(state: AppState, cfg: Config) -> Panel:
    global _frame
    _frame = (_frame + 1) % len(SPINNER)
    spin = SPINNER[_frame]

    btc_status = Text("● BTC观察", style="bold cyan")
    paused = Text(" ⏸暂停", style="bold yellow") if state.manual_entry_paused else Text("")

    uptime_s = int(state.uptime_seconds)
    h, m, s = uptime_s // 3600, (uptime_s % 3600) // 60, uptime_s % 60
    now_str = time.strftime("%H:%M:%S")
    drop_pct = state.btc_realtime_drop * 100

    unrealized = sum(
        (p.current_price - p.entry_price) / p.entry_price
        * (p.total_cost_usdt if p.total_cost_usdt > 0 else p.amount * p.entry_price / cfg.leverage)
        * cfg.leverage
        for p in state.positions.values()
        if p.entry_price > 0
    )

    header = Text()
    header.append(f" {spin} ", style="bold bright_green")
    header.append("🧅 洋葱狙击 R45  ", style="bold cyan")
    header.append(f"{now_str} ", style="dim")
    header.append(btc_status)
    header.append(paused)

    drop_style = "bright_red" if drop_pct < -0.3 else ("yellow" if drop_pct < 0 else "bright_green")
    header.append(f"  BTC:{drop_pct:+.2f}% ", style=drop_style)

    spark = _sparkline(list(state.btc_drop_history), 20)
    header.append_text(spark)

    header.append(f"  {h:02d}:{m:02d}:{s:02d}", style="dim")

    if state.radar_active:
        header.append(f"  ⚡雷达:{state.radar_coin_count}", style="bright_green")
        if state.radar_alerts > 0:
            header.append(f"↯{state.radar_alerts}", style="bright_yellow")
            if state.radar_last_alert:
                header.append(f" {state.radar_last_alert}", style="bold bright_yellow")
    else:
        header.append(f"  ⚡雷达:OFF", style="dim")

    header.append(f"  扫:{state.scanned_count}", style="dim")
    header.append(
        f" 预:{len(state.warmup_list)} 急:{len(state.crash_list)} 监:{len(state.watchlist)}",
        style="dim",
    )
    header.append(f" 仓:{state.position_count}/{cfg.max_positions}", style="bold white")

    pnl_style = "bright_green" if state.daily_realized_pnl >= 0 else "bright_red"
    header.append(f"  P&L:{state.daily_realized_pnl:+.2f}U", style=pnl_style)
    unr_style = "bright_green" if unrealized >= 0 else "bright_red"
    header.append(f" 浮:{unrealized:+.2f}U", style=unr_style)

    mode_str = "🟡模拟" if cfg.paper_trading_enabled else "💹实盘"
    header.append(f"  {mode_str}", style="bold")

    return Panel(header, style="bold", padding=(0, 1))


# ─────────────────────────────────────────────────────────────────────────────
# Watchlist
# ─────────────────────────────────────────────────────────────────────────────

_LEVEL_SHORT = {
    "⭐⭐⭐历史级": "★³历史",
    "⭐⭐  季度级":  "★²季度",
    "⭐     月度级": "★月度",
    "🔻   24h急跌":  "🔻24h",
    "—":             "—",
}


def _build_watchlist_table(state: AppState) -> Table:
    table = Table(
        box=box.SIMPLE_HEAD, show_footer=False,
        header_style="bold cyan", expand=True,
    )
    table.add_column("币种",   style="bold white",  width=10)
    table.add_column("级别",   style="yellow",       width=6)
    table.add_column("跌幅",   justify="right",      width=7)
    table.add_column("价格",   justify="right",      width=12)
    table.add_column("锚定",   justify="right",      width=12)
    table.add_column("回踩",   justify="right",      width=8)
    table.add_column("买占",   justify="right",      width=6)
    table.add_column("评分",   justify="right",      width=5)
    table.add_column("费率",   justify="right",      width=7)
    table.add_column("状态",   width=8)

    watchlist = state.watchlist
    if not watchlist:
        table.add_row("—", "等待扫描", "", "", "", "", "", "", "", "")
        return table

    for sym in list(watchlist):
        coin = state.history_data.get(sym)
        es = state.engine_states.get(sym)
        name = sym.replace("/USDT:USDT", "")

        level_raw = coin.level.value if coin else "—"
        level_str = _LEVEL_SHORT.get(level_raw, level_raw[:6])

        drop_pct = coin.pct_change_24h * 100 if coin else 0
        drop_style = "bright_red" if drop_pct <= -8 else ("red" if drop_pct <= -5 else "dim")
        drop_str = Text(f"{drop_pct:+.1f}%", style=drop_style)

        if es:
            price_str = f"{es.current_price:.6f}"
        elif coin and coin.ohlcv:
            price_str = f"{coin.ohlcv[-1][4]:.6f}"
        else:
            price_str = "—"

        if es and es.anchor_price:
            anchor_str = f"{es.anchor_price:.6f}"
            if es.retrace_pct is not None:
                retrace_str = f"{es.retrace_pct:+.2f}%"
            elif es.peak_price and es.anchor_price > 0:
                bounce = (es.peak_price - es.anchor_price) / es.anchor_price * 100
                retrace_str = f"↑{bounce:.1f}%" if bounce > 0 else "—"
            else:
                retrace_str = "—"
            cvd_str = f"{es.cvd_ratio*100:.0f}%" if es.cvd_ratio else "—"
            a_str = f"{getattr(es, 'impact_score_A', 0):.1f}" if getattr(es, "impact_score_A", 0) else "—"
        elif es:
            anchor_str = "寻底"
            retrace_str = "—"
            cvd_str = "—"
            a_str = "—"
        else:
            anchor_str = retrace_str = cvd_str = a_str = "—"

        fr_str = f"{coin.funding_rate*100:+.3f}%" if coin and coin.funding_rate != 0 else "—"

        if es:
            status_map = {
                EngineStatus.IDLE:       ("🔎寻底", "dim"),
                EngineStatus.LEFT_FOOT:  ("🦶左脚", "yellow"),
                EngineStatus.RIGHT_FOOT: ("🦵右脚", "bright_yellow"),
                EngineStatus.CONFIRMED:  ("✅确认", "bright_green"),
            }
            status_label, status_style = status_map.get(es.status, ("—", "dim"))
        else:
            status_label, status_style = "待启动", "dim"

        row_style = "on dark_green" if sym in state.positions else ""

        table.add_row(
            name, level_str, drop_str, price_str, anchor_str,
            retrace_str, cvd_str, a_str, fr_str,
            Text(status_label, style=status_style),
            style=row_style,
        )

    return table


# ─────────────────────────────────────────────────────────────────────────────
# Orderbook + Recent Trades (恢复旧版实时盘口)
# ─────────────────────────────────────────────────────────────────────────────

MIN_TRADE_USDT = 80.0


def _pick_orderbook_symbol(state: AppState) -> str | None:
    candidates: list[tuple[str, int, int]] = []
    for sym in list(state.watchlist):
        es = state.engine_states.get(sym)
        if not es:
            continue
        pri = STATUS_PRIORITY.get(es.status, 0)
        activity = len(state.trade_deques.get(sym, []))
        candidates.append((sym, pri, activity))
    if not candidates:
        return None
    candidates.sort(key=lambda x: (x[1], x[2]), reverse=True)
    return candidates[0][0]


def _build_orderbook_panel(state: AppState) -> Panel:
    target_sym = _pick_orderbook_symbol(state)

    if not target_sym:
        empty = Text("等待成交数据...\n\n", style="dim", justify="center")
        empty.append("Engine 启动后将自动展示\n", style="dim")
        return Panel(empty, title="[bold cyan]最新成交[/bold cyan]", border_style="cyan")

    es = state.engine_states.get(target_sym)
    display_name = target_sym.replace("/USDT:USDT", "")

    status_map = {
        EngineStatus.IDLE:       ("空闲",  "dim"),
        EngineStatus.LEFT_FOOT:  ("🦶左脚", "yellow"),
        EngineStatus.RIGHT_FOOT: ("🦵右脚", "bright_yellow"),
        EngineStatus.CONFIRMED:  ("✅确认", "bright_green"),
    }
    status_label = "—"
    if es:
        status_label, _ = status_map.get(es.status, ("—", "dim"))

    lines = Text()

    trades_deque = state.trade_deques.get(target_sym)
    if trades_deque and len(trades_deque) > 0:
        all_trades = list(trades_deque)
        filtered = [t for t in all_trades
                    if t.get("price", 0) * t.get("amount", 0) >= MIN_TRADE_USDT]
        if not filtered:
            filtered = all_trades[-15:]
        recent = filtered[-15:]

        buy_vol, sell_vol = 0.0, 0.0
        for t in reversed(recent):
            p = t.get("price", 0)
            a = t.get("amount", 0)
            s = t.get("side", "")
            vol = p * a

            if s == "buy":
                buy_vol += vol
            elif s == "sell":
                sell_vol += vol

            is_buy = s == "buy"
            color = "bright_green" if is_buy else "bright_red"
            tag = "买" if is_buy else "卖"

            if vol >= 10000:
                vol_style = f"bold {color}"
                lines.append(f"{tag}", style=f"bold {color}")
                lines.append(f" {p:.6f}", style=color)
                lines.append(f"  {a:>10.1f}", style=color)
                lines.append(f" {vol:>7.0f}U", style=vol_style)
                lines.append(" 🔥", style=vol_style)
            elif vol >= 3000:
                lines.append(f"{tag}", style=f"bold {color}")
                lines.append(f" {p:.6f}", style=color)
                lines.append(f"  {a:>10.1f}", style=color)
                lines.append(f" {vol:>7.0f}U", style=f"bold {color}")
            else:
                lines.append(f"{tag}", style=f"bold {color}")
                lines.append(f" {p:.6f}", style=color)
                lines.append(f"  {a:>10.1f}", style="dim")
                lines.append(f" {vol:>7.0f}U", style=color)

            lines.append(f"\n")

        lines.append("─" * 36 + "\n", style="dim")
        total = buy_vol + sell_vol
        buy_pct = buy_vol / total * 100 if total > 0 else 50
        bar_w = 18
        buy_bar = int(buy_pct / 100 * bar_w)
        sell_bar = bar_w - buy_bar
        lines.append("▓" * buy_bar, style="bright_green")
        lines.append("░" * sell_bar, style="bright_red")
        lines.append(f" 买{buy_pct:.0f}%", style="bright_green")
        lines.append(f" 卖{100-buy_pct:.0f}%\n", style="bright_red")

        if es:
            a = getattr(es, "impact_score_A", 0) or 0
            a_style = "bright_green" if a >= 6 else ("yellow" if a >= 4 else "dim")
            lines.append(f"A ", style="dim")
            lines.append(f"{a:.1f}", style=f"bold {a_style}")
            cvd_r = es.cvd_ratio or 0
            lines.append(f"  CVD {cvd_r*100:.0f}%\n", style="dim")
    else:
        lines.append(" 等待成交数据...\n", style="dim")

    return Panel(
        lines,
        title=f"[bold cyan]最新成交[/bold cyan] {display_name} {status_label}",
        border_style="cyan",
    )


# ─────────────────────────────────────────────────────────────────────────────
# Position Panel (增强版：价格标尺 + PnL 进度条)
# ─────────────────────────────────────────────────────────────────────────────

def _build_position_panel(state: AppState, cfg: Config) -> Panel:
    if not state.positions:
        return Panel(
            Text("  暂无持仓\n", style="dim", justify="center"),
            title="[bold magenta]持仓管理[/bold magenta]",
            border_style="magenta",
        )

    content = Text()
    for sym, pos in list(state.positions.items()):
        name = sym.replace("/USDT:USDT", "")
        pnl_pct = pos.unrealized_pnl_pct
        pnl_style = "bright_green" if pnl_pct >= 0 else "bright_red"
        cost = pos.total_cost_usdt if pos.total_cost_usdt > 0 else (pos.amount * pos.entry_price / cfg.leverage)
        pnl_usdt = cost * cfg.leverage * pnl_pct

        content.append(f" {name:<12}", style="bold white")
        side_str = "LONG🔺" if pos.side == "long" else "SHORT🔻"
        content.append(f"{side_str} ", style="bold cyan")
        content.append(f"{pos.entry_type.upper():<5}", style="dim")
        content.append(f"{pnl_pct*100:+.2f}%", style=f"bold {pnl_style}")
        content.append(f" ({pnl_usdt:+.2f}U)", style=pnl_style)
        if float(getattr(pos, "impact_score_A", 0) or 0) > 0:
            content.append(f" A={float(pos.impact_score_A):.1f}", style="cyan")
        if pos.position_mult > 1:
            content.append(f" ×{pos.position_mult:.0f}", style="yellow")
        content.append("\n")

        # 硬止损使用 ATR 调整后的 effective_hard_stop，与 _risk_monitor 实际逻辑一致
        _eff_hs = cfg.effective_hard_stop(pos.trailing_atr_pct or cfg.trailing_min_pct)
        stop_price = pos.trailing_stop_price if pos.trailing_active else pos.entry_price * (1 - _eff_hs)
        ruler = _price_ruler(stop_price, pos.entry_price, pos.current_price)
        content.append("  ")
        content.append_text(ruler)
        stop_dist = (pos.current_price - stop_price) / pos.current_price * 100 if pos.current_price > 0 and stop_price > 0 else 0
        if pos.trailing_active:
            content.append(f" 🔒{pos.trailing_stop_price:.4f}", style="bright_yellow")
        else:
            content.append(f" ⏳硬止", style="dim")
        content.append(f" ↕{stop_dist:.1f}%\n", style="dim")

        bar = _pnl_bar(pnl_pct)
        content.append("  ")
        content.append_text(bar)
        hold_sec = time.time() - pos.opened_at if pos.opened_at > 0 else 0
        hold_min = int(hold_sec / 60)
        content.append(f" {hold_min}分", style="dim")
        content.append(f" 峰:{pos.peak_price:.6f}\n", style="dim")

    return Panel(
        content,
        title="[bold magenta]持仓管理[/bold magenta]",
        border_style="magenta",
    )


# ─────────────────────────────────────────────────────────────────────────────
# P&L + Risk (合并为一个面板)
# ─────────────────────────────────────────────────────────────────────────────

def _build_stats_panel(state: AppState, cfg: Config) -> Panel:
    content = Text()

    # ── P&L ──
    realized = state.daily_realized_pnl
    unrealized = sum(
        (p.current_price - p.entry_price) / p.entry_price
        * (p.total_cost_usdt if p.total_cost_usdt > 0 else p.amount * p.entry_price / cfg.leverage)
        * cfg.leverage
        for p in state.positions.values()
        if p.entry_price > 0
    )
    total = realized + unrealized

    r_style = "bright_green" if realized >= 0 else "bright_red"
    u_style = "bright_green" if unrealized >= 0 else "bright_red"
    t_style = "bright_green" if total >= 0 else "bright_red"

    content.append(" 已实现 ", style="bold")
    content.append(f"{realized:+.2f}U", style=r_style)
    content.append("  未实现 ", style="bold")
    content.append(f"{unrealized:+.2f}U", style=u_style)
    content.append("  总计 ", style="bold")
    content.append(f"{total:+.2f}U\n", style=f"bold {t_style}")

    tc = state.daily_total_count
    wc = state.daily_win_count
    wr = (wc / tc * 100) if tc > 0 else 0
    wr_style = "bright_green" if wr >= 50 else ("yellow" if tc == 0 else "bright_red")

    wins = [t["pnl_usdt"] for t in state.trade_history if t.get("pnl_usdt", 0) >= 0]
    losses = [t["pnl_usdt"] for t in state.trade_history if t.get("pnl_usdt", 0) < 0]
    avg_win = sum(wins) / len(wins) if wins else 0
    avg_loss = abs(sum(losses) / len(losses)) if losses else 0
    ratio = avg_win / avg_loss if avg_loss > 0 else 0
    ratio_style = "bright_green" if ratio >= 1.5 else ("yellow" if ratio >= 1.0 else ("bright_red" if tc > 0 else "dim"))

    content.append(f" 胜率 {wc}/{tc} ", style="bold")
    content.append(f"({wr:.0f}%)", style=wr_style)
    content.append(f"  盈亏比 ", style="bold")
    content.append(f"{ratio:.2f}", style=ratio_style)

    streak = 0
    for t in reversed(state.trade_history):
        if t.get("pnl_usdt", 0) < 0:
            streak += 1
        else:
            break
    if streak > 0:
        content.append(f"  连败{streak}", style="bright_red")
    if state.daily_max_loss > 0:
        content.append(f"  最大亏{state.daily_max_loss:.2f}U", style="bright_red")
    content.append("\n")

    # ── R45 Risk (per-coin) ──
    now_ms = int(time.time() * 1000)
    cb_max = cfg.cb_losses if cfg.cb_losses > 0 else 2
    ls_dict = getattr(state, 'loss_streak', {})
    cb_dict = getattr(state, 'cb_until', {})
    phs_dict = getattr(state, 'post_hs_until', {})
    if not isinstance(ls_dict, dict):
        ls_dict = {}
    if not isinstance(cb_dict, dict):
        cb_dict = {}
    if not isinstance(phs_dict, dict):
        phs_dict = {}

    active_cb = {s: t for s, t in cb_dict.items() if t > now_ms}
    active_phs = {s: t for s, t in phs_dict.items() if t > now_ms}
    max_streak = max(ls_dict.values(), default=0)

    nonzero_streaks = {s: v for s, v in ls_dict.items() if v > 0}
    if nonzero_streaks:
        content.append(" 连亏 ", style="bold")
        for sym, streak_val in sorted(nonzero_streaks.items(), key=lambda x: -x[1]):
            name = sym.replace("/USDT:USDT", "")[:6]
            bar_width = 6
            fill = int(min(streak_val / cb_max, 1.0) * bar_width) if cb_max > 0 else 0
            bar_style = "bright_green"
            if streak_val >= cb_max:
                bar_style = "bright_red blink"
            elif streak_val >= cb_max - 1:
                bar_style = "bright_yellow"
            content.append(f"{name}:", style="bold white")
            content.append("█" * fill, style=bar_style)
            content.append("░" * (bar_width - fill), style="dim")
            content.append(f"{streak_val}/{cb_max} ", style=bar_style)
    else:
        content.append(" 连亏 0", style="dim")

    for sym, t in active_cb.items():
        name = sym.replace("/USDT:USDT", "")[:6]
        remain_min = (t - now_ms) // 60000
        content.append(f" 🚫{name}{remain_min}分", style="bold red")
    for sym, t in active_phs.items():
        name = sym.replace("/USDT:USDT", "")[:6]
        remain_min = (t - now_ms) // 60000
        content.append(f" ⏳{name}{remain_min}分", style="yellow")
    if state.manual_entry_paused:
        content.append(" ⏸暂停", style="bold red")
    content.append(f"  累亏{state.daily_loss_usdt:.2f}U", style="bright_red" if state.daily_loss_usdt > 0 else "dim")

    # 持仓止损摘要
    for sym, pos in list(state.positions.items()):
        name = sym.replace("/USDT:USDT", "")[:8]
        sl_icon = "📡" if pos.last_native_sl > 0 else "✗"
        sl_color = "bright_green" if pos.last_native_sl > 0 else "bright_red"
        sl_type = "移动" if pos.trailing_active else "硬止"
        content.append(f"  {name}:{sl_type}", style="dim")
        content.append(f"{sl_icon}", style=sl_color)

    return Panel(
        content,
        title="[bold green]P&L · 风控[/bold green]",
        border_style="green",
    )


# ─────────────────────────────────────────────────────────────────────────────
# Event Panel
# ─────────────────────────────────────────────────────────────────────────────

# ─────────────────────────────────────────────────────────────────────────────
# ─────────────────────────────────────────────────────────────────────────────

def _build_event_panel(state: AppState) -> Panel:
    lines = Text()
    events = list(state.events)
    evt_count = len(events)

    if not events:
        lines.append("  等待事件...\n", style="dim")
    else:
        CAT_STYLE = {
            "📡": "cyan",    "🔍": "yellow",    "⚡": "bright_green",
            "⚠️": "bright_red", "✅": "green",   "💰": "magenta",
            "🛡️": "blue",    "💓": "bright_blue", "🔮": "bright_magenta",
            "🚨": "bold bright_red", "📈": "bright_green", "♻️": "cyan",
            "🛑": "bold red", "⛔": "red",
        }
        for ts, cat, msg in events[-25:]:
            t_str = time.strftime("%H:%M:%S", time.localtime(ts))
            style = CAT_STYLE.get(cat, "white")
            lines.append(f" {t_str} ", style="dim")
            lines.append(f"{cat} ", style=style)
            lines.append(f"{msg}\n", style=style)

    return Panel(
        lines,
        title=f"[bold white]事件流[/bold white] [dim]({evt_count})[/dim]",
        border_style="white",
    )


# ─────────────────────────────────────────────────────────────────────────────
# Main Loop
# ─────────────────────────────────────────────────────────────────────────────

def tui_allowed(cfg, stream=None) -> bool:
    """Real-money execution must never share a process with Rich Live rendering."""
    if not (cfg.use_testnet or cfg.dry_run):
        return False
    if os.environ.get("YC_NO_TUI", "").strip().lower() in {"1", "true"}:
        return False
    try:
        return bool((sys.stdout if stream is None else stream).isatty())
    except Exception:
        return False


async def tui_loop(state: AppState, cfg: Config) -> None:
    """
    TUI 主协程：使用 Rich Live 每 cfg.tui_refresh_rate 秒刷新一次
    布局：
      Header (3)
      Watchlist (ratio 2)
      Events (ratio 2)  | Orderbook (ratio 2)
      Positions (ratio 1) | Stats (ratio 1)
    """
    console = Console()

    with Live(console=console, refresh_per_second=1 / cfg.tui_refresh_rate,
              screen=True, auto_refresh=False,
              redirect_stdout=False, redirect_stderr=False) as live:
        while True:
            try:
                layout = Layout()
                cols = [
                    Layout(name="header",     size=3),
                    Layout(name="watchlist",  ratio=2),
                ]
                cols.extend([
                    Layout(name="middle",     ratio=3),
                    Layout(name="bottom",     ratio=2),
                ])
                layout.split_column(*cols)

                layout["middle"].split_row(
                    Layout(name="events",     ratio=3),
                    Layout(name="orderbook",  ratio=2),
                )
                layout["bottom"].split_row(
                    Layout(name="positions",  ratio=3),
                    Layout(name="stats",      ratio=2),
                )
                layout["header"].update(_build_header(state, cfg))
                layout["watchlist"].update(
                    Panel(
                        _build_watchlist_table(state),
                        title="[bold cyan]监控列表[/bold cyan]",
                        border_style="cyan",
                    )
                )
                layout["events"].update(_build_event_panel(state))
                layout["orderbook"].update(_build_orderbook_panel(state))
                layout["positions"].update(_build_position_panel(state, cfg))
                layout["stats"].update(_build_stats_panel(state, cfg))

                live.update(layout, refresh=True)
            except Exception:
                log.exception("TUI 渲染失败")

            await asyncio.sleep(cfg.tui_refresh_rate)
