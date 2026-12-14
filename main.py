"""
🧅 洋葱狙击系统 (yangcong) — 主入口
极端微观双底反转狙击系统 v1.1

启动方式：
    python main.py

实盘模式（非 testnet）会要求终端二次确认，防止误操作。
"""
from __future__ import annotations
import asyncio
import os
import sys
import traceback
from pathlib import Path

import ccxt.pro as ccxtpro
from rich.console import Console
from rich.panel import Panel
from rich.text import Text

from core.config import Config
from core.http_transport import (
    binance_future_options,
    event_loop_lag_loop,
    force_aiohttp_threaded_resolver,
)
from core.state import AppState
from services.logger import setup_logger, get_logger
from core.scanner import scanner_loop, radar_loop
from core.radar_fourth import FourthCrashShadow
from core.engine import engine_manager_loop
from core.trade_feed import TradeFeedSupervisor
from core.entry_opt_live import LiveEntryFilter, confirmation_quote_loop
from core.entry_opt_store import DecisionWriter
from core.entry_opt_diagnostics import ConfirmationDiagnostics
from core.memory_maintenance import memory_maintenance_loop
from core.market_guard import market_guard_loop
from core.liquidation_stream import liquidation_stream_loop
from core.live_start_auth import (
    consume_start_ticket,
    refresh_restart_lease,
    restart_lease_heartbeat_loop,
)
from core.market_regime import market_regime_loop
from core.oi import oi_loop
from core.pool_crowd import pool_crowd_loop
from core.research import ResearchStore, research_stamp_loop
from core.microstructure import (
    MicrostructureResearchObserver,
    microstructure_research_loop,
)
from core.wall_ledger import WallLedgerObserver, wall_ledger_research_loop
from core.oms import OrderManager, bind_oms, oms_order_event_loop, oms_reconcile_loop
from core.cockpit import cockpit_loop, live_album_loop
from core.manual_hold_view import manual_hold_loop
from core.executor import (
    executor_loop, orphan_scanner_loop, prepare_entry_settings, recover_positions,
)
from core.paper_shadow import paper_shadow_loop
from core.paper_shadow_cfg import load_paper_shadow_config
from services.tui import tui_loop, tui_allowed
from services.bot import TelegramNotifier, bot_loop

console = Console()
log     = None  # 启动后赋值


# ─────────────────────────────────────────────────────────────────────────────
# 启动检查
# ─────────────────────────────────────────────────────────────────────────────

def _print_banner() -> None:
    banner = Text()
    banner.append("\n🧅  洋葱狙击系统\n", style="bold cyan")
    banner.append("   极端微观双底反转狙击 v1.1\n", style="dim")
    banner.append("   ARCHITECTURE: 大周期找底 + 恐慌验证 + 小周期确认 + 毫秒执行\n", style="dim")
    console.print(Panel(banner, border_style="cyan", padding=(0, 2)))


def _live_mode_confirm() -> None:
    """实盘模式启动前的红色警告 + 二次确认"""
    console.print(
        Panel(
            Text(
                "⚠️  警告：当前为【实盘模式】\n\n"
                "系统将使用真实资金在币安合约市场进行交易。\n"
                "一旦启动，将自动开平仓，产生真实盈亏。\n\n"
                "请确认你已经：\n"
                "  ✓ 在 testnet 上完整验证过系统逻辑\n"
                "  ✓ 确认账户只存入了可承受损失的资金\n"
                "  ✓ 了解所有风控参数的含义",
                style="bold red",
            ),
            title="[bold red]实盘模式警告[/bold red]",
            border_style="red",
        )
    )
    confirm = input("\n请输入 [yes] 继续，或直接回车退出: ").strip().lower()
    if confirm not in ("yes", "yes i understand", "y"):
        console.print("[yellow]已取消启动。[/yellow]")
        sys.exit(0)


# ─────────────────────────────────────────────────────────────────────────────
# 守护进程自动拉起
# ─────────────────────────────────────────────────────────────────────────────

# ─────────────────────────────────────────────────────────────────────────────
# 交易所初始化
# ─────────────────────────────────────────────────────────────────────────────

async def _init_exchange(cfg: Config):
    """初始化 ccxt.pro binanceusdm，配置杠杆"""
    exchange = ccxtpro.binanceusdm({
        "apiKey":  cfg.api_key,
        "secret":  cfg.api_secret,
        "options": binance_future_options(),
        "enableRateLimit": True,
    })
    exchange.yc_transport_role = "trading_private"
    if cfg.use_testnet:
        exchange.set_sandbox_mode(True)
        log.info("交易所已切换到 Testnet 模式")
    else:
        log.info("交易所已切换到实盘模式")

    # 验证 API 连通性
    try:
        balance = await exchange.fetch_balance()
        usdt    = balance.get("USDT", {}).get("free", 0)
        log.info(f"API 连通成功 | 可用余额: {usdt:.2f} USDT")
        console.print(f"[green]✓ API 连接成功 | 可用余额: {usdt:.2f} USDT[/green]")
    except Exception as e:
        log.error(f"API 连通测试失败: {e}")
        console.print(f"[red]✗ API 连接失败: {e}[/red]")
        raise

    return exchange


async def _init_public_exchange(cfg: Config, role: str):
    """独立无密钥公开行情客户端；绝不装载实盘密钥。"""
    exchange = ccxtpro.binanceusdm({
        "options": binance_future_options(),
        "enableRateLimit": True,
    })
    exchange.yc_transport_role = role
    if cfg.use_testnet:
        exchange.set_sandbox_mode(True)
    try:
        await exchange.load_markets()
    except Exception:
        await exchange.close()
        raise
    return exchange


async def _init_research_exchange(cfg: Config):
    """研究流公开行情/REST 客户端。"""
    return await _init_public_exchange(cfg, "research_public")


async def _init_market_exchange(cfg: Config):
    """实盘逐笔公共行情客户端，与带密钥交易客户端隔离。"""
    return await _init_public_exchange(cfg, "market_public")


# ─────────────────────────────────────────────────────────────────────────────
# .env 热调（每 30 秒轮询一次，检测参数变化）
# ─────────────────────────────────────────────────────────────────────────────

async def _hot_reload_loop(cfg: Config, notify, state) -> None:
    _log = get_logger("hot-reload")
    _log.info("热调服务启动，每 30 秒检查 .env 变更")
    while True:
        await asyncio.sleep(30)
        try:
            changes = cfg.reload_hot_params()
            try:
                from ops import research_runtime_hooks
                hook_changes = research_runtime_hooks.on_hot_reload(cfg, state)
                if hook_changes:
                    changes = list(changes or []) + list(hook_changes)
            except Exception as hook_exc:
                _log.debug(f"研究队列热调钩子失败: {hook_exc}")
            if changes:
                msg = "🔧 参数热调生效：\n" + "\n".join(f"  • {c}" for c in changes)
                _log.info(msg.replace("\n", " | "))
                await notify(msg)
        except Exception as e:
            _log.warning(f"热调失败: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# 主协程
# ─────────────────────────────────────────────────────────────────────────────

async def main() -> None:
    global log

    # ── 加载配置 ─────────────────────────────────────────────────────
    try:
        cfg = Config()
        cfg.validate()
    except ValueError as e:
        console.print(f"[red]配置错误: {e}[/red]")
        sys.exit(1)

    # ── 初始化日志 ────────────────────────────────────────────────────
    setup_logger(cfg.log_file, cfg.log_level)
    log = get_logger("main")
    log.info("=" * 60)
    log.info("洋葱狙击系统启动")
    log.info(f"模式: {'Testnet' if cfg.use_testnet else '实盘'}")
    log.info(f"杠杆: {cfg.leverage}x | 单仓: {cfg.margin_budget_usdt}U | 最大持仓: {cfg.max_positions}")
    log.info("=" * 60)

    # 必须在 CCXT/aiohttp 创建任何连接器之前生效。只改变域名解析实现，
    # 不改变请求地址、交易参数、信号逻辑或风控阈值。
    force_aiohttp_threaded_resolver()
    log.info("HTTP DNS 解析已固定为 aiohttp ThreadedResolver")

    _print_banner()

    # ── 实盘二次确认 ──────────────────────────────────────────────────
    if not cfg.use_testnet:
        use_start_ticket = "--live-start-ticket" in sys.argv[1:]
        if use_start_ticket:
            sys.argv.remove("--live-start-ticket")
        start_reason = consume_start_ticket() if use_start_ticket else None
        if start_reason:
            refresh_restart_lease()
            log.warning(f"实盘后台启动票据已消费 reason={start_reason}")
        elif sys.stdin.isatty():
            _live_mode_confirm()
        else:
            console.print(
                "[red]拒绝实盘后台启动：缺少有效的一次性启动票据。"
                "请通过 ./yc start 或 ./yc restart 启动。[/red]"
            )
            sys.exit(1)

    # ── 初始化交易所 ──────────────────────────────────────────────────
    console.print("[cyan]正在连接币安 API...[/cyan]")
    try:
        exchange = await _init_exchange(cfg)
    except Exception:
        sys.exit(1)

    # 研究流和入场行情检查共用无密钥客户端。初始化失败时不回退实盘客户端；
    # 研究采集会停，缺少内存盘口的新开仓也会按安全原则拒绝。
    research_exchange = None
    try:
        research_exchange = await _init_research_exchange(cfg)
        log.info("研究公开行情/REST 客户端已独立初始化（无实盘密钥）")
    except Exception as exc:
        log.warning(
            "公开行情客户端初始化失败：研究网络采集关闭，"
            f"缺少内存盘口的新开仓将拒绝: {exc}"
        )

    # 实盘逐笔必须走独立无密钥客户端；失败不回退带密钥交易客户端。
    market_exchange = None
    try:
        market_exchange = await _init_market_exchange(cfg)
        log.info("实盘公共逐笔客户端已独立初始化（无实盘密钥）")
    except Exception as exc:
        log.warning(
            "实盘公共行情客户端初始化失败：新开仓将保持关闭，"
            f"已有仓位的平仓/止损仍走交易客户端: {exc}"
        )

    # ── 初始化共享状态 ────────────────────────────────────────────────
    state    = AppState()
    state.entry_opt_filter = None
    state.entry_opt_writer = None
    if cfg.live_confirmation_policy != "LEGACY" or cfg.live_r45_entry_source == "fourth":
        state.entry_opt_diagnostics = ConfirmationDiagnostics()
        state.entry_opt_filter = LiveEntryFilter(cfg, depth_history=cfg.live_r45_entry_source != "fourth")
        try:
            state.entry_opt_writer = DecisionWriter(Path(__file__).resolve().parent / "data/entry_opt")
        except Exception as exc:
            log.error("确认过滤审计写入器初始化失败: %s", exc)

    def _make_confirmation_quote_client():
        # Dedicated unauthenticated client. Rebuilding it cannot affect protection.
        client = ccxtpro.binanceusdm({"newUpdates": True, "enableRateLimit": True,
                                     "options": binance_future_options()})
        client.yc_transport_role = "confirmation_quotes_public"
        if cfg.use_testnet:
            client.set_sandbox_mode(True)
        if market_exchange is not None and market_exchange.markets:
            client.set_markets_from_exchange(market_exchange)
        return client
    state.ws_exchanges = {
        "main": exchange,
        "research": research_exchange,
        "market": market_exchange,
    }
    async def _make_market_exchange():
        return await _init_market_exchange(cfg)
    state.trade_feed = TradeFeedSupervisor(
        state, cfg, market_exchange,
        client_factory=_make_market_exchange,
    )
    notifier = TelegramNotifier(cfg.tg_bot_token, cfg.tg_chat_id)

    # ── 研究分析初始化（纯度量；网络客户端隔离，失败不影响交易）─────────
    if cfg.research_telemetry_enabled:
        try:
            state.research_store = ResearchStore(
                buffered_writes=True,
                write_queue_max=cfg.research_write_queue_max,
            )
            log.info("研究分析已启用（实时路径非阻塞入队 + 独立落盘 + 前向收益打标）")
            console.print("[green]✓ 研究分析已启用[/green]")
        except Exception as e:
            log.error(f"研究分析初始化失败（非致命，继续）: {e}")
            console.print(f"[yellow]⚠ 研究分析初始化失败（非致命）: {e}[/yellow]")
    if cfg.radar_fourth_shadow_enabled or cfg.live_r45_entry_source == "fourth":
        if state.research_store is None or market_exchange is None:
            log.warning("急跌第四次未启动：研究库或公共成交行情不可用")
            if cfg.live_r45_entry_source == "fourth":
                log.critical("第四次实盘入口不可用，已禁用旧入口且不会回退")
        else:
            checkpoint = Path(__file__).resolve().parent / "data" / "radar_fourth_checkpoint.json"
            state.radar_fourth_shadow = FourthCrashShadow(
                state, cfg, checkpoint_path=checkpoint if cfg.live_r45_entry_source == "fourth" else None,
            )
    # 始终创建旁路观察器，开关关闭时只保持空闲；这样热开启无需触碰交易对象。
    state.microstructure_observer = MicrostructureResearchObserver(
        state, cfg, state.research_store
    )
    state.wall_ledger_observer = WallLedgerObserver(
        state, cfg, state.research_store
    )
    # ── 统一 OMS：先落意图、再发单；启动必须完成历史非终态订单对账 ──────
    try:
        state.oms = OrderManager(shadow=state.research_store, state=state)
        bind_oms(exchange, state.oms)
        oms_ok, oms_reason = await state.oms.reconcile_startup(exchange, track_resolved_fills=True)
        if oms_ok:
            log.info("OMS 启动对账完成")
        else:
            log.error(f"OMS 启动对账未通过（新开仓保持关闭）: {oms_reason}")
    except Exception as e:
        oms_ok, oms_reason = False, f"OMS 初始化/对账失败: {e}"
        log.exception(oms_reason)
        console.print(f"[red]⛔ {oms_reason}；新开仓保持关闭[/red]")

    # ── 恢复交易所已有持仓 ────────────────────────────────────────────
    console.print("[cyan]正在检查交易所已有持仓...[/cyan]")
    n_recovered = await recover_positions(exchange, state, cfg, notifier.send)
    if n_recovered:
        console.print(f"[green]✓ 从交易所恢复 {n_recovered} 个持仓，风控已接管[/green]")
    else:
        console.print("[dim]无已有持仓[/dim]")

    # 持仓恢复会清理/重挂遗留委托；完成后再做一次 OMS 对账，避免把已安全清理的
    # 启动前挂单永久留作 NOT_READY blocker。
    if state.oms is not None:
        try:
            oms_ok, oms_reason = await state.oms.reconcile_startup(exchange, track_resolved_fills=True)
        except Exception as e:
            oms_ok, oms_reason = False, f"OMS 恢复后复核失败: {e}"
            log.exception(oms_reason)

    # READY 门只控制新增风险。恢复失败时已有仓位的风控、止损和平仓仍照常运行。
    ready_reasons = []
    if not oms_ok:
        ready_reasons.append(oms_reason or "OMS 对账失败")
    if state.oms is not None and state.oms.fill_adoptions_snapshot():
        ready_reasons.append("OMS 恢复的成交等待验仓和止损接管")
    if not state.position_sync_ok:
        ready_reasons.append("R45 持仓同步失败")
    state.startup_ready = not ready_reasons
    state.readiness_reason = "；".join(ready_reasons)
    if state.startup_ready:
        log.info("交易就绪门 READY：OMS/R45 恢复均已完成")
        console.print("[green]✓ 交易就绪门 READY[/green]")
    else:
        msg = f"交易就绪门 NOT_READY：{state.readiness_reason}"
        log.critical(msg)
        console.print(f"[red]⛔ {msg}；仅允许保护性止损/平仓[/red]")

    async def _prepare_entry_at_left_foot(symbol: str):
        if not state.startup_ready:
            return False, float(cfg.leverage), "交易就绪门尚未通过，跳过左脚预热"
        return await prepare_entry_settings(
            exchange, state, cfg, symbol, notifier.send,
        )

    state.entry_preflight_prepare = _prepare_entry_at_left_foot

    # ── 守护进程由 ./yc 独家管理（避免双实例），main.py 不再自拉 ──

    console.print("[cyan]冷启动中，正在拉取全场历史数据（约 2-3 分钟）...[/cyan]")
    log.info("系统初始化完成，启动所有协程")

    # ── 启动所有协程（分组 supervisor：辅助组崩溃不影响核心组）──────────
    _enable_tui = tui_allowed(cfg)
    if not _enable_tui:
        log.info("TUI 已禁用；实盘主进程不运行动态终端，状态由网页观测台读取")

    async def _supervised_auxiliary():
        """辅助组：崩溃后自动重启，不影响核心功能"""
        aux_tasks = {
            "scanner": lambda: scanner_loop(exchange, state, cfg),
            "radar":   lambda: radar_loop(exchange, state, cfg),
            "engine":  lambda: engine_manager_loop(exchange, state, cfg, notifier.send),
            "trade_feed": lambda: state.trade_feed.run(),
            "bot":     lambda: bot_loop(state, cfg, exchange, notifier),
            "reload":  lambda: _hot_reload_loop(cfg, notifier.send, state),
            "event_loop_health": lambda: event_loop_lag_loop(state),
            "memory_maintenance": lambda: memory_maintenance_loop(state),
            "orphan":  lambda: orphan_scanner_loop(exchange, state, cfg, notifier.send),
            # 大盘状态模块（合并 相对强度/grind/缓跌带 → 单一状态+连续风险分，软性喂评分/仓位）
            "regime": lambda: market_regime_loop(exchange, state, cfg, notifier.send),
            # OI 持仓量轮询（信号增强⑤）——5m×4，给计分旁路用，勿改语义
            "oi": lambda: oi_loop(exchange, state, cfg, notifier.send),
            # 研究分析打标：隔离于决策路径，每 10s 用进程内当前价盖前向收益。
            "research_stamp": lambda: research_stamp_loop(state, cfg),
            # 成交微观研究：实际池复用现有流，影子独有币才增加轻量订阅。
            "microstructure_research": lambda: microstructure_research_loop(
                research_exchange, state, cfg
            ),
            "wall_ledger_research": lambda: wall_ledger_research_loop(
                research_exchange, state, cfg
            ),
            # 观测台只读快照（网页读 data/cockpit.json，不连交易所）
            "cockpit": lambda: cockpit_loop(state, cfg),
            "live_album": lambda: live_album_loop(state, cfg),
            # 手动持仓：网页命令队列 + 仓/挂单 sidecar（dashboard 不连交易所）
            "manual_hold": lambda: manual_hold_loop(exchange, state, cfg, notifier.send),
            # OMS 用户数据订单流：实时推进 ACK/PARTIAL/FILLED/CANCELED 状态。
            "oms_orders": lambda: oms_order_event_loop(exchange, state, cfg),
            "oms_reconcile": lambda: oms_reconcile_loop(exchange, state, cfg),
        }
        if not cfg.use_testnet:
            aux_tasks["restart_lease_heartbeat"] = restart_lease_heartbeat_loop
        if research_exchange is not None:
            aux_tasks.update({
                # 进预选/急跌池拉 24h 多空/OI/资金费（只记账，不进开平仓门）
                "pool_crowd": lambda: pool_crowd_loop(research_exchange, state, cfg),
                # 全市场强平流只写研究内存桶，不进入交易对象。
                "liquidation": lambda: liquidation_stream_loop(
                    research_exchange, state, cfg
                ),
            })
        # 真钱微观跟拍挂在这条循环上；纸仓虚拟账由 PAPER_SHADOW_ABS_ENABLED 开关。
        if research_exchange is not None:
            aux_tasks["paper_shadow"] = lambda: paper_shadow_loop(
                research_exchange, state, cfg, notifier.send
            )
            log.info(
                "微观跟拍循环已挂载（纸仓虚拟账 %s）",
                "开" if load_paper_shadow_config().enabled else "关",
            )
        if _enable_tui:
            aux_tasks["tui"] = lambda: tui_loop(state, cfg)
        if state.entry_opt_filter is not None:
            aux_tasks["confirmation_quotes"] = lambda: confirmation_quote_loop(
                state, cfg, _make_confirmation_quote_client)
        if state.radar_fourth_shadow is not None and state.radar_fourth_shadow.checkpoint_path is not None:
            aux_tasks["fourth_checkpoint"] = state.radar_fourth_shadow.checkpoint_loop
        running: dict[str, asyncio.Task] = {}
        # L1 修复：每个模块独立的"下次允许重启时间"，避免串行 sleep 造成 N 个崩溃 N×5s 恢复
        next_restart_at: dict[str, float] = {n: 0.0 for n in aux_tasks}
        for name, factory in aux_tasks.items():
            running[name] = asyncio.create_task(factory(), name=name)

        import time as _time
        while True:
            await asyncio.sleep(2)
            now = _time.time()
            for name, task in list(running.items()):
                if not task.done():
                    continue
                if task.cancelled():
                    # 外层正在 cleanup（gather 收到异常时取消所有 task），不应重启
                    continue
                exc = task.exception()
                if exc:
                    log.error(f"辅助模块 [{name}] 异常退出: {exc}")
                    state.evt("⚠️", f"{name} 崩溃，正在重启...")
                else:
                    log.warning(f"辅助模块 [{name}] 意外结束")
                if now < next_restart_at[name]:
                    continue  # 该模块自己的冷却中，先放着
                next_restart_at[name] = now + 5  # 同模块连环崩溃间至少 5s
                running[name] = asyncio.create_task(aux_tasks[name](), name=name)

    try:
        await asyncio.gather(
            # 核心组：任一崩溃 → 整个系统停止（需人工介入）
            market_guard_loop(exchange, state, cfg, notifier.send),
            executor_loop(
                exchange, state, cfg, notifier.send,
                market_data_exchange=research_exchange,
            ),
            # 辅助组：独立 supervisor 管理
            _supervised_auxiliary(),
        )
    except KeyboardInterrupt:
        log.info("用户中断（Ctrl+C），开始关闭...")
        console.print("\n[yellow]正在安全退出...[/yellow]")
    except Exception as e:
        log.critical(f"核心模块异常退出: {e}", exc_info=True)
        console.print(f"[red]严重错误: {e}[/red]")
        traceback.print_exc()
    finally:
        if state.entry_opt_writer is not None:
            await asyncio.to_thread(state.entry_opt_writer.close)
        # 取消执行器遗留的 fire-and-forget 任务（风控 / 开仓）
        bg = [t for t in list(state.background_tasks) if not t.done()]
        for t in bg:
            t.cancel()
        if bg:
            await asyncio.gather(*bg, return_exceptions=True)
            log.info(f"已取消 {len(bg)} 个后台任务")

        path_writer = getattr(state, "live_path_writer", None)
        if path_writer is not None and not await path_writer.close():
            log.warning("研究轨迹保存未完成，请检查 live_path_writer 状态")

        try:
            await exchange.close()
            log.info("交易所连接已关闭")
        except Exception:
            pass
        market_clients = []
        feed = getattr(state, "trade_feed", None)
        live_market = getattr(feed, "exchange", None) if feed is not None else None
        for client in (live_market, market_exchange):
            if client is not None and client not in market_clients:
                market_clients.append(client)
        for client in market_clients:
            try:
                await client.close()
            except Exception:
                pass
        if market_clients:
            log.info("实盘公共行情连接已关闭")
        try:
            if research_exchange is not None:
                await research_exchange.close()
                log.info("研究公开行情连接已关闭")
        except Exception:
            pass
        try:
            if state.oms:
                state.oms.close()
        except Exception:
            pass
        try:
            if state.research_store:
                state.research_store.close()
        except Exception:
            pass
        log.info("洋葱狙击系统已退出")
        console.print("[cyan]再见 🧅[/cyan]")


# ─────────────────────────────────────────────────────────────────────────────
# 入口
# ─────────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
