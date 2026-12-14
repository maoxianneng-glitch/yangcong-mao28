"""
全局共享状态 — 所有模块通过 AppState 读写，写操作须持有 lock (R45 版)
"""
from __future__ import annotations
import asyncio
import json
import logging
import math
import os
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Optional, Set

from core.models import CoinHistory, EngineState, Position, Signal

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_DATA_DIR = os.path.join(_PROJECT_ROOT, "data")
_POS_FILE = os.path.join(_DATA_DIR, "positions.json")
_LOG = logging.getLogger("state")
_FOURTH_RESTRICTION_SECONDS = 24 * 3600


def _breadth_ladder_symbols_for_disk(ladder: dict | None) -> dict:
    """落盘只留锚、笔数、记下时间。时间缺了就省略，不改开仓判断。"""
    out: dict[str, dict] = {}
    symbols = (ladder or {}).get("symbols") if isinstance(ladder, dict) else None
    if not isinstance(symbols, dict):
        return out
    for sym, row in symbols.items():
        if not isinstance(row, dict):
            continue
        try:
            anchor = float(row.get("anchor") or 0)
            n = int(row.get("n") or 0)
        except (TypeError, ValueError):
            continue
        if anchor <= 0 or n <= 0:
            continue
        item = {"anchor": anchor, "n": n}
        try:
            noted = float(row.get("at") or 0)
        except (TypeError, ValueError):
            noted = 0.0
        if noted > 0:
            item["at"] = noted
        out[str(sym)] = item
    return out


@dataclass
class AppState:
    # ── Scanner 输出 ─────────────────────────────────────────
    history_data:  dict[str, CoinHistory]  = field(default_factory=dict)
    watchlist:     list[str]               = field(default_factory=list)
    # 双池（DUAL_POOL_ENABLED）：预热 + 急跌；watchlist = 并集（急跌优先占位）
    warmup_list:   list[str]               = field(default_factory=list)
    crash_list:    list[str]               = field(default_factory=list)
    # {symbol: {until, score, reason, drop_1m, drop_3m, drop_24h}}
    crash_meta:    dict[str, dict]         = field(default_factory=dict)

    # ── Micro-Engine 输出 ────────────────────────────────────
    engine_states: dict[str, EngineState]  = field(default_factory=dict)
    trade_deques:  dict[str, deque]        = field(default_factory=dict)
    watchlist_event: asyncio.Event         = field(default_factory=asyncio.Event)

    # ── 信号队列（Engine → Executor，优先级队列：ATL > LOW90 > LOW30）─
    signal_queue:  asyncio.PriorityQueue   = field(default_factory=lambda: asyncio.PriorityQueue(maxsize=50))
    # 影子 A∧B → 本地纸仓（与 signal_queue / OMS 隔离）
    paper_shadow_queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=100))
    # 评分拒 / 开仓前跳过的同口径微观快照；独立队列，避免挤占开仓信号
    paper_shadow_reject_queue: asyncio.Queue = field(
        default_factory=lambda: asyncio.Queue(maxsize=200)
    )
    paper_shadow_positions: dict = field(default_factory=dict)  # candidate_id → PaperShadowPosition
    paper_shadow_opened_ids: set = field(default_factory=set)
    paper_shadow_rejected_ids: set = field(default_factory=set)
    paper_shadow_symbol_cooldown: dict = field(default_factory=dict)
    # candidate_id → 开仓后价格路径轨道（MFE/MAE/分档收益）；独立于持仓，平仓后继续跟满窗口
    paper_shadow_paths: dict = field(default_factory=dict)
    # 真钱微观相机（与纸仓同一本 v4 相册，book_source=live）
    live_micro_paths: dict = field(default_factory=dict)
    live_micro_opened_ids: set = field(default_factory=set)
    live_micro_rejected_ids: set = field(default_factory=set)

    # ── Executor 输出 ────────────────────────────────────────
    positions:     dict[str, Position]     = field(default_factory=dict)
    # 正在执行开仓流程的 symbol（已占用名额，防止并发信号突破 max_positions）
    pending_open_symbols: set[str]         = field(default_factory=set)
    # 瞬时开仓任务所有权；不持久化，不代表交易所订单状态。
    entry_open_owners: dict[tuple[str, str], object] = field(default_factory=dict)
    # 正在执行平仓的 symbol，防止风控轮询与手动平仓并发双平
    closing_symbols: set[str]              = field(default_factory=set)
    # 执行器 fire-and-forget 任务，退出时需 cancel
    background_tasks: Set[asyncio.Task]      = field(default_factory=set)
    # Engine 左脚阶段调用的入场账户设置预热器；由 main 注入，避免 Engine 持有交易所。
    entry_preflight_prepare: object = None

    # ── BTC / 全场观察（不参与开仓准入）──────────────────────
    btc_realtime_drop:       float = 0.0   # 当前分钟内 BTC 实时跌幅
    btc_minute_open:         float = 0.0   # BTC 当前分钟开盘价
    btc_pct_change_24h:      float = 0.0   # R19①: BTC 24h 有符号涨跌幅（负=在跌），radar_loop 维护
    # BTC 辅助 R45（market_guard._btc_tick_guard 维护）：检测到 BTC 跌破 60s 高点≥dual_btc_drop_min% 即开窗。
    btc_assist_event_ts:     int   = 0     # 最近一次 BTC 下杀事件时间戳(ms)；engine 据此识别新窗口起点
    btc_assist_window_until: int   = 0     # 当前 BTC 下杀窗口结束时间(ms)；event_ts + assist_window_ms
    # R34 广度门：全局滚动信号日志 [(ts_sec, symbol)]，engine 在信号确认时 append；判定近窗口内全市场扎堆的不同币数
    recent_signal_events:    deque = field(default_factory=lambda: deque(maxlen=2000))

    # ── 系统控制 ─────────────────────────────────────────────
    manual_entry_paused: bool = False        # /stop_all 触发后置 True
    # 启动恢复完成前 fail-closed：只禁止新开仓，不阻断已有仓位的止损/平仓。
    startup_ready:   bool  = False
    readiness_reason: str = "启动恢复尚未完成"
    # 公共行情传输熔断：只禁止新开仓，不影响已有仓位的止损/平仓。
    market_feed_ok: bool = True
    market_feed_reason: str = ""
    # 逐笔订阅按 shard 合并，坏掉的只是其中一片。这里记没有在线订阅的币，
    # 只挡这些币的新开仓；同一时刻其它 shard 的币行情是好的，不该被连坐。
    market_feed_stale_symbols: set = field(default_factory=set)
    trade_feed: object = None
    position_sync_ok: bool = False
    position_protection_blocked: bool = False
    start_time:      float = field(default_factory=time.time)
    scanned_count:   int   = 0             # 已扫描的币种数量

    # 统一订单管理器（由 main 初始化并绑定交易所）。
    oms:             object = None

    # 只供 cockpit 暴露脱敏后的 WS client/订阅计数；不得序列化 exchange 本体。
    ws_exchanges: dict[str, object] = field(default_factory=dict)
    ws_unsubscribe_metrics: dict[str, int] = field(default_factory=lambda: {
        "ok": 0,
        "failed": 0,
    })
    event_loop_health: dict[str, object] = field(default_factory=dict)
    # 公共市场 REST 的短缓存/single-flight；禁止用于订单和仓位。
    market_rest_cache: object = None

    # ── 下架检测 ─────────────────────────────────────────────
    delist_guard:    object = None          # DelistGuard 实例，由 scanner 初始化

    # ── 研究分析（旧字段名 shadow 仅为构造兼容）────────────────
    shadow:          object = None          # ResearchStore，由 main 初始化
    # radar → engine → OMS 共用候选 episode id，成交/拒绝可回溯到同一条研究链。
    shadow_candidate_ids: dict[str, str] = field(default_factory=dict)
    research_discovery_ids: dict[str, str] = field(default_factory=dict)
    pool_discovery_meta: dict[str, dict] = field(default_factory=dict)
    shadow_elastic_watchlist: list[str] = field(default_factory=list)
    shadow_pool_snapshot: dict = field(default_factory=dict)
    shadow_pool_snapshot_signature: str = ""
    # 成交微观研究观察器；只写研究数据，不参与 Engine/V5/Executor。
    microstructure_observer: object = None

    # ── 重构阶段二：大盘状态 + OI ─────────────────────────────
    # market_regime：合并 相对强度/grind/缓跌带 的单一大盘状态，由 market_regime_loop 维护。
    #   label ∈ {正常, BTC阴跌, BTC急跌踩踏, BTC强势}；risk ∈ [0,1] 连续风险分；flush=急跌踩踏(优质抄底窗)。
    market_regime:   dict = field(default_factory=lambda: {
        "label": "正常", "risk": 0.0, "flush": False, "btc24h": 0.0, "updated": 0.0,
    })
    # market_breadth：全市场 24h 跌幅广度。down_ratio>门槛时 can_open_position 拒新开仓。
    #   预聚合而非开仓时现算：开仓热路径不该遍历全市场 history_data。
    market_breadth:  dict = field(default_factory=lambda: {
        "down_ratio": None, "down_3pct_ratio": None, "down_5pct_ratio": None,
        "median_24h_pct": None, "sample_count": 0, "updated": 0.0,
    })
    # 收绿回合阶梯：{armed, symbols:{symbol:{anchor,n}}}。超过进入线才 armed，回到释放线才清。
    breadth_ladder:  dict = field(default_factory=dict)
    fourth_breadth_ladder: dict = field(default_factory=dict)
    # 同币跟单下沿：第 1 笔的信号时间。满窗口后失效。只服务开仓门。
    followup_range_anchor: dict = field(default_factory=dict)
    followup_range_seeded: bool = False
    # oi_data：{symbol: {"oi", "d5m", "d15m", "d3h", "ts"}}，由 oi_loop 维护。
    # d3h 只作研究对照（标定脚本用的是 3h 口径），不参与任何打分；样本不足整
    # 3 小时时为 None。
    oi_data:         dict = field(default_factory=dict)
    # 预选/急跌池 24h 拥挤缓存：进池就拉 1h×24，开仓快照冻结同批摘要。
    # 完整且新鲜的 oi_change_24h_ratio 供 R45 持续下坠门只读；其余仍为研究字段。
    pool_crowd_cache: dict = field(default_factory=dict)

    # ── R45 风控状态（per-coin）─────────────────────────────────
    loss_streak:     dict[str, int] = field(default_factory=dict)   # {symbol: 连续亏损计数}
    cb_until:        dict[str, int] = field(default_factory=dict)   # {symbol: 小黑屋结束 ms epoch}
    post_hs_until:   dict[str, int] = field(default_factory=dict)  # {symbol: 贤者时间结束 ms epoch}
    hard_cd_until:   dict[str, int] = field(default_factory=dict)  # R19③: {symbol: 绝对硬冷却结束 ms epoch}（任何亏损置位，命中即拒，无评分豁免）

    # ── 同币再开仓限制（B+D）──────────────────────────────────
    # 历史开仓价只保留做诊断，不再作为跨 episode 的永久硬拒绝。
    # 短时重复接刀由 strict_drop_episodes 的更低新脚门控；
    # 跨 episode 的亏损再开由 reentry_close_events 在有限窗口内提高 A/B 门槛。
    # recent_entry_ts 仅供组合风险观测。
    last_entry_price: dict[str, float]     = field(default_factory=dict)   # {symbol: 最近一次开仓价，仅诊断}
    recent_entry_ts:  dict[str, list[float]] = field(default_factory=dict) # {symbol: [开仓 ts 列表]}
    # 同币亏损加档：[{ts, pnl_pct}]，pnl_pct 为价格收益率（-0.02 = -2%）
    reentry_close_events: dict[str, list[dict]] = field(default_factory=dict)
    # 高振幅急跌 episode：symbol → 锁存/已消费左脚/真实成交次数。
    # episode_id 由首次跨过高振幅门时生成，不绑 Scanner discovery；
    # 出池再进或重启都继承。UNLOCK_SEC>0 时从锁存/最后平仓起满此时长才结束；
    # 为 0 时仍走价格恢复+安静窗。
    strict_drop_episodes: dict[str, dict] = field(default_factory=dict)
    # 已结束 episode 的紧凑墓碑；保留候选/成交计数，承接取消后迟到成交。
    strict_drop_episode_tombstones: dict[str, list[dict]] = field(default_factory=dict)
    # Engine 已发射但 Executor 尚未收口的严格档候选（瞬时态，不持久化）。
    strict_signal_inflight: dict[str, str] = field(default_factory=dict)

    # ── 快速小黑屋（新 D：短时连亏）────────────────────────────
    # 窗口内止损次数达到 quick_cb_threshold 时，触发 quick_cb_cooldown_sec 的临时锁仓
    recent_stop_ts: dict[str, list[float]] = field(default_factory=dict)   # {symbol: [止损 ts 列表]}

    # ── 全场雷达状态 ──────────────────────────────────────────
    radar_active:      bool  = False        # 雷达是否已连接
    radar_coin_count:  int   = 0            # 雷达监听的币种数量
    radar_alerts:      int   = 0            # 雷达触发监控池更新的次数
    radar_last_alert:  str   = ""           # 最近一次雷达捕获的币名
    radar_prices:      dict[str, float] = field(default_factory=dict)  # 全场最新价，供雷达样本后续打标
    radar_last_update_ts: float = 0.0         # miniTicker 最近成功更新时间（可观测性/陈旧告警）
    radar_fourth_shadow: object = None
    radar_24h_highs: dict[str, float] = field(default_factory=dict)
    fourth_atr_cache: dict[str, tuple[float, float]] = field(default_factory=dict)
    fourth_entry_bbo: dict[str, tuple[int, int, float, float, float]] = field(default_factory=dict)
    fourth_quote_streams: dict[int, dict] = field(default_factory=dict)
    fourth_entry_restricted_until: dict[str, float] = field(default_factory=dict)

    # ── 事件流（TUI 实时展示）────────────────────────────────
    events: deque = field(default_factory=lambda: deque(maxlen=80))

    # ── 当日统计（TUI 展示用）───────────────────────────────
    daily_loss_count:  int   = 0       # 当日止损次数
    daily_loss_usdt:   float = 0.0     # 当日累计亏损（USDT，正数表示亏损额）
    daily_reset_date:  str   = ""      # 上次重置日期 "YYYY-MM-DD"

    # ── P&L 统计（TUI 展示用）──────────────────────────────
    daily_win_count:   int   = 0       # 当日盈利平仓次数
    daily_total_count: int   = 0       # 当日总平仓次数
    daily_realized_pnl: float = 0.0    # 当日已实现盈亏（USDT，含正负）
    daily_max_loss:    float = 0.0     # 当日最大单笔亏损（正数）
    trade_history:     list  = field(default_factory=list)   # 近期平仓记录 [{pnl_usdt, pnl_pct, symbol, ts}]
    btc_drop_history:  deque = field(default_factory=lambda: deque(maxlen=60))  # BTC 跌幅 sparkline 数据

    # ── 统一资格与组合风险观测（不参与旧信号计算）──────────────
    data_eligibility_by_symbol: dict[str, dict] = field(default_factory=dict)
    data_eligibility_mismatch_count: int = 0
    portfolio_risk_snapshot: dict = field(default_factory=dict)
    portfolio_risk_observations: deque = field(default_factory=lambda: deque(maxlen=200))
    portfolio_entry_ts_s: deque = field(default_factory=lambda: deque(maxlen=2000))
    # 已通过组合风险门、但尚未成交/撤销的订单风险；key 为 strategy:symbol。
    # 组合风险快照会把它们的保证金、名义价值和最坏亏损一并计入。
    pending_entry_risk_by_key: dict[str, dict] = field(default_factory=dict)

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def evt(self, cat: str, msg: str) -> None:
        """推送一条事件到 TUI 事件流（无锁；在单 asyncio 事件循环内并发 append 与快照读通常安全）"""
        self.events.append((time.time(), cat, msg))

    def maybe_reset_daily(self) -> None:
        """按 UTC 自然日重置当日统计计数器（幂等）。

        必须在任何写 daily_* 计数之前调用，否则静默日会让手动平仓的计数
        跨天累计、混入前一天数据。
        """
        import datetime as _dt
        today_str = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%d")
        if self.daily_reset_date == today_str:
            return
        self.daily_reset_date   = today_str
        self.daily_loss_count   = 0
        self.daily_loss_usdt    = 0.0
        self.daily_win_count    = 0
        self.daily_total_count  = 0
        self.daily_realized_pnl = 0.0
        self.daily_max_loss     = 0.0
        _LOG.info(f"当日统计计数器已重置 ({today_str})")

    def track_background_task(self, task: asyncio.Task) -> None:
        """登记需随进程退出而取消的后台任务"""
        self.background_tasks.add(task)
        task.add_done_callback(lambda t: self.background_tasks.discard(t))

    @property
    def position_count(self) -> int:
        return len(self.positions)

    @property
    def uptime_seconds(self) -> float:
        return time.time() - self.start_time

    @property
    def research_store(self):
        return self.shadow

    @research_store.setter
    def research_store(self, value) -> None:
        self.shadow = value

    @property
    def research_candidate_ids(self) -> dict[str, str]:
        return self.shadow_candidate_ids

    # ── 迁移别名：旧代码/旧插件可读写，新代码只使用正式名称 ──────────
    @property
    def trading_ready(self) -> bool:
        return self.startup_ready

    @trading_ready.setter
    def trading_ready(self, value: bool) -> None:
        self.startup_ready = bool(value)

    @property
    def system_paused(self) -> bool:
        return self.manual_entry_paused

    @system_paused.setter
    def system_paused(self, value: bool) -> None:
        self.manual_entry_paused = bool(value)

    def can_open_position(self, symbol: str, max_positions: int, cfg=None) -> tuple[bool, str]:
        """判断是否可以开仓，返回 (是否可以, 拒绝原因)。
        须由调用方持有 ``state.lock``。
        """
        if not self.startup_ready:
            return False, self.readiness_reason or "交易系统尚未就绪"
        if not bool(getattr(self, "market_feed_ok", True)):
            return False, getattr(self, "market_feed_reason", "") or "公共行情未就绪，禁止新开仓"
        stale_feed = getattr(self, "market_feed_stale_symbols", None)
        if stale_feed and symbol in stale_feed:
            return False, "该币逐笔订阅未在线，禁止新开仓"
        if self.oms is not None:
            try:
                unresolved = int(self.oms.metrics().get("unresolved") or 0)
                if unresolved:
                    return False, f"OMS 有 {unresolved} 笔未确认订单，禁止新增风险"
            except Exception:
                return False, "OMS 状态读取失败，禁止新增风险"
        if cfg is not None and not bool(getattr(cfg, "paper_trading_enabled", False)):
            uncovered = [
                sym for sym, pos in self.positions.items()
                if not bool(getattr(pos, "native_sl_order_id", ""))
                or float(getattr(pos, "last_native_sl", 0.0) or 0.0) <= 0
            ]
            if uncovered:
                return False, f"托管仓位缺少交易所原生止损: {','.join(sorted(uncovered))}"
        if self.manual_entry_paused:
            return False, "系统已暂停"
        # 收绿阶梯在 decide_breadth_ladder，需要信号触发价，不在这里一刀切。
        # 注：BTC 慢磨阴跌暂停（grind_pause）已下线，慢磨判断改由 market_regime 大盘状态模块以连续风险分承接（v5）。
        if self.delist_guard and hasattr(self.delist_guard, 'is_delisting'):
            if self.delist_guard.is_delisting(symbol):
                return False, f"{symbol} 在下架黑名单中"
        if symbol in self.pending_open_symbols:
            return False, f"{symbol} 正在开仓中"
        # R45 per-coin 小黑屋
        now_ms = int(time.time() * 1000)
        sym_cb = self.cb_until.get(symbol, 0)
        if sym_cb > 0 and now_ms < sym_cb:
            return False, f"{symbol} 小黑屋中 (剩余{(sym_cb - now_ms) // 60000}分钟)"
        # R19③ 绝对硬冷却：任何亏损平仓后命中即拒，无评分豁免（软冷却 post_hs 仍可被高分击穿，此处不可）
        sym_hard_cd = self.hard_cd_until.get(symbol, 0)
        if sym_hard_cd > 0 and now_ms < sym_hard_cd:
            return False, f"{symbol} 硬冷却中 (剩余{(sym_hard_cd - now_ms) // 60000}分钟)"
        if symbol in self.positions:
            if not bool(getattr(cfg, "same_symbol_stack_enabled", False)):
                return False, f"{symbol} 已有持仓"
            return True, f"{symbol} 已有持仓，允许同币加仓"
        if self.position_count + len(self.pending_open_symbols) >= max_positions:
            return False, f"已达最大持仓数 {max_positions}"
        return True, ""

    def fourth_entry_restricted(self, symbol: str, now_s: float | None = None) -> bool:
        now = time.time() if now_s is None else now_s
        return self.fourth_entry_restricted_until.get(symbol, 0) > now

    def restrict_fourth_entry(self, symbol: str) -> None:
        self.fourth_entry_restricted_until[symbol] = time.time() + _FOURTH_RESTRICTION_SECONDS
        self.save_positions()

    def decide_breadth_ladder(self, symbol: str, trigger_price: float, cfg, *, observe_only=False) -> tuple[bool, str]:
        """收绿回合阶梯。须由调用方持有 state.lock。

        严格超过进入线才武装。武装后第一笔记锚并拒，之后须比上一信号价再低一档。
        回到释放线及以下才清锚。中间带维持原状。没数或过期：这一笔照常，锚不动。
        """
        from core.market_regime import apply_breadth_ladder, breadth_regime
        if cfg is None or not bool(getattr(cfg, "live_breadth_gate_enabled", False)):
            return True, ""
        now = time.time()
        mode = breadth_regime(
            self.market_breadth,
            enabled=True,
            enter_ratio=float(getattr(cfg, "live_breadth_max_down_ratio", 0.60) or 0.60),
            release_ratio=float(getattr(cfg, "live_breadth_release_ratio", 0.50) or 0.50),
            max_age_s=float(getattr(cfg, "live_breadth_max_age_s", 180.0) or 0.0),
            now=now,
        )
        ladder_field = "fourth_breadth_ladder" if observe_only else "breadth_ladder"
        ladder = getattr(self, ladder_field) or {}
        armed = bool(ladder.get("armed"))
        if mode in {"off", "unknown"}:
            return True, ""
        if mode == "release":
            if armed or ladder.get("symbols"):
                setattr(self, ladder_field, {"armed": False, "symbols": {}})
                if not observe_only:
                    self.save_positions()
            return True, ""
        if mode == "hold" and not armed:
            return True, ""
        try:
            price = float(trigger_price)
        except (TypeError, ValueError):
            price = 0.0
        if price <= 0:
            return False, "breadth_no_price"
        step = float(getattr(cfg, "live_breadth_step_pct", 0.05) or 0.05)
        allowed, reason, new_state, changed = apply_breadth_ladder(
            ladder,
            symbol=symbol,
            price=price,
            step=step,
        )
        if changed:
            setattr(self, ladder_field, new_state)
            if not observe_only:
                self.save_positions()
        return allowed, reason

    # ── 同币再开仓限制（B+D）──────────────────────────────────
    def check_reentry_allowed(self, symbol: str, trigger_price: float, cfg) -> tuple[bool, str]:
        """Legacy hook: historical entry price no longer blocks a new episode.

        Same-episode repeat entries are guarded by ``strict_candidate_allowed``.
        Cross-episode losses use the finite-window A/B ladder in
        ``reentry_stack_extra_mins``.
        """
        del symbol, trigger_price, cfg
        return True, ""

    def reentry_stack_extra_mins(self, symbol: str, cfg) -> tuple[float, float, int]:
        """36h 亏损加档的额外 A/B。未启用或 0 档返回 (0, 0, 0)。"""
        from core.reentry_stack import compute_reentry_tier, mins_for_tier, parse_ladder

        if not bool(getattr(cfg, "reentry_stack_enabled", False)):
            return 0.0, 0.0, 0
        max_tier = int(getattr(cfg, "reentry_stack_max_tier", 0) or 0)
        window_h = float(getattr(cfg, "reentry_stack_window_h", 0) or 0)
        if max_tier <= 0 or window_h <= 0:
            return 0.0, 0.0, 0
        tier = compute_reentry_tier(
            self.reentry_close_events.get(symbol) or [],
            now_ts=time.time(),
            window_s=window_h * 3600.0,
            loss_pct_min=float(getattr(cfg, "reentry_stack_loss_pct", 0.02) or 0.02),
            max_tier=max_tier,
        )
        a_lad = parse_ladder(
            getattr(cfg, "reentry_stack_a", ""), (5.0, 5.5, 6.0, 6.5), n=max_tier,
        )
        b_lad = parse_ladder(
            getattr(cfg, "reentry_stack_b", ""), (0.50, 0.55, 0.60, 0.65), n=max_tier,
        )
        extra_a, extra_b = mins_for_tier(tier, a_ladder=a_lad, b_ladder=b_lad)
        return extra_a, extra_b, tier

    def _append_reentry_close(self, symbol: str, pnl_pct: float, cfg) -> None:
        window_h = float(getattr(cfg, "reentry_stack_window_h", 36) or 36)
        keep_s = max(window_h, 1.0) * 3600.0 * 2.0
        now = time.time()
        rows = [
            ev for ev in (self.reentry_close_events.get(symbol) or [])
            if isinstance(ev, dict)
            and isinstance(ev.get("ts"), (int, float))
            and now - float(ev["ts"]) <= keep_s
        ]
        rows.append({"ts": now, "pnl_pct": float(pnl_pct)})
        self.reentry_close_events[symbol] = rows[-32:]

    def _strict_episode_row(
        self, symbol: str, episode_id: str, *, create: bool = False,
    ) -> dict | None:
        eid = str(episode_id or "")
        row = self.strict_drop_episodes.get(symbol)
        if isinstance(row, dict):
            current_eid = str(row.get("episode_id") or "")
            if current_eid and (not eid or current_eid == eid):
                return row
        if not create:
            return None
        if not eid:
            return None
        row = {
            "episode_id": eid,
            "latched": False,
            "latched_ts": 0.0,
            "last_high_amp_ts": 0.0,
            "last_observed_ts": 0.0,
            "episode_low": 0.0,
            "max_amp": 0.0,
            "last_emitted_foot_low": 0.0,
            "last_emitted_candidate_id": "",
            "emitted_candidates": [],
            "last_open_foot_low": 0.0,
            "actual_open_count": 0,
            "opened_candidate_ids": [],
            "awaiting_lower_foot": False,
            "last_exit_ts": 0.0,
            "ended_ts": 0.0,
            "updated_ts": time.time(),
        }
        self.strict_drop_episodes[symbol] = row
        self.strict_signal_inflight.pop(symbol, None)
        return row

    def current_strict_episode_id(self, symbol: str) -> str:
        row = self._strict_episode_row(symbol, "")
        if not row or not bool(row.get("latched")):
            return ""
        return str(row.get("episode_id") or "")

    def latch_strict_drop_episode(
        self, symbol: str, episode_id: str, *, amplitude: float, event_ts_s: float,
        price: float = 0.0,
    ) -> bool:
        """锁存整次高振幅急跌。返回 True 表示本次从普通档切入严格档。"""
        # 已有活跃瀑布时必须继承它；新 discovery id 不得换行清零。
        active_eid = self.current_strict_episode_id(symbol)
        row = self._strict_episode_row(
            symbol, active_eid or episode_id, create=True,
        )
        assert row is not None
        newly = not bool(row.get("latched"))
        event_ts = float(event_ts_s or time.time())
        row["latched"] = True
        if newly:
            row["latched_ts"] = event_ts
        row["last_high_amp_ts"] = max(
            float(row.get("last_high_amp_ts") or 0.0), event_ts,
        )
        row["last_observed_ts"] = max(
            float(row.get("last_observed_ts") or 0.0), event_ts,
        )
        px = float(price or 0.0)
        old_low = float(row.get("episode_low") or 0.0)
        if px > 0 and (old_low <= 0 or px < old_low):
            row["episode_low"] = px
        row["max_amp"] = max(float(row.get("max_amp") or 0.0), float(amplitude or 0.0))
        row["updated_ts"] = time.time()
        return newly

    def observe_strict_drop_episode(
        self, symbol: str, *, event_ts_s: float, price: float,
    ) -> bool:
        """更新活跃瀑布的最低价/观测时间；返回是否有实质变化。"""
        row = self._strict_episode_row(symbol, "")
        if not row or not bool(row.get("latched")):
            return False
        changed = False
        event_ts = float(event_ts_s or 0.0)
        if event_ts > float(row.get("last_observed_ts") or 0.0):
            row["last_observed_ts"] = event_ts
            changed = True
        px = float(price or 0.0)
        old_low = float(row.get("episode_low") or 0.0)
        if px > 0 and (old_low <= 0 or px < old_low):
            row["episode_low"] = px
            changed = True
        if changed:
            row["updated_ts"] = time.time()
        return changed

    def maybe_end_strict_drop_episode(
        self, symbol: str, *, event_ts_s: float, price: float, cfg,
        symbol_busy: bool, recovery_window_confirmed: bool = False,
        external_order_busy: bool = False,
    ) -> bool:
        """TTL 到期，或（UNLOCK_SEC=0 时）完整恢复窗+安静窗后才结束。有仓/OMS 不解禁。"""
        row = self._strict_episode_row(symbol, "")
        if (
            not row
            or not bool(row.get("latched"))
            or symbol_busy
            or external_order_busy
        ):
            return False
        event_ts = float(event_ts_s or 0.0)
        unlock_s = float(getattr(cfg, "live_amp_strict_unlock_sec", 0) or 0)
        if unlock_s > 0:
            anchor = max(
                float(row.get("latched_ts") or 0.0),
                float(row.get("last_exit_ts") or 0.0),
            )
            if anchor <= 0 or event_ts - anchor < unlock_s:
                return False
            return self._commit_strict_episode_end(symbol, row, event_ts)
        if not recovery_window_confirmed:
            return False
        last_high_amp_ts = float(
            row.get("last_high_amp_ts") or row.get("latched_ts") or 0.0
        )
        quiet_s = float(getattr(cfg, "live_amp_strict_window_sec", 180) or 180)
        if last_high_amp_ts <= 0 or event_ts - last_high_amp_ts < quiet_s:
            return False
        low = float(row.get("episode_low") or 0.0)
        px = float(price or 0.0)
        recovery = float(getattr(cfg, "live_amp_strict_min", 0.10) or 0.10)
        if low <= 0 or px < low * (1.0 + recovery):
            return False
        return self._commit_strict_episode_end(symbol, row, event_ts)

    def _commit_strict_episode_end(
        self, symbol: str, row: dict, event_ts: float,
    ) -> bool:
        tombstone = dict(row)
        tombstone["latched"] = False
        tombstone["ended_ts"] = event_ts
        tombstone["updated_ts"] = time.time()
        history = [
            dict(item) for item in self.strict_drop_episode_tombstones.get(symbol, [])
            if isinstance(item, dict)
            and str(item.get("episode_id") or "") != str(row.get("episode_id") or "")
        ]
        history.append(tombstone)
        self.strict_drop_episode_tombstones[symbol] = history[-8:]
        self.strict_drop_episodes.pop(symbol, None)
        self.strict_signal_inflight.pop(symbol, None)
        return True

    def strict_drop_latched(self, symbol: str, episode_id: str = "") -> bool:
        row = self._strict_episode_row(symbol, episode_id)
        return bool(row and row.get("latched"))

    def strict_candidate_allowed(
        self, symbol: str, episode_id: str, foot_low: float, cfg,
    ) -> tuple[bool, str]:
        """严格 episode 候选前置门：新脚更低 + 真实开仓上限。"""
        eid = str(episode_id or "")
        if not eid:
            return True, ""
        row = self._strict_episode_row(symbol, eid)
        if not row or not bool(row.get("latched")):
            return False, "strict_episode_stale"
        max_entries = int(getattr(cfg, "live_amp_strict_max_entries", 2) or 2)
        if int(row.get("actual_open_count") or 0) >= max_entries:
            return False, "strict_episode_open_cap"
        low = float(foot_low or 0.0)
        if low <= 0:
            return False, "strict_episode_invalid_foot"
        drop = float(getattr(cfg, "live_amp_strict_new_foot_drop", 0.05) or 0.05)
        if bool(row.get("awaiting_lower_foot")):
            reference = float(row.get("last_open_foot_low") or 0.0)
        else:
            reference = float(row.get("last_emitted_foot_low") or 0.0)
        if reference > 0 and low > reference * (1.0 - drop) + 1e-12:
            return False, "strict_episode_need_lower_foot"
        return True, ""

    def reserve_strict_candidate(
        self, symbol: str, episode_id: str, candidate_id: str,
        foot_low: float, cfg,
    ) -> tuple[bool, str]:
        """发射前原子占位：同脚一次，且防止 Executor 获得时间片前重复入队。"""
        ok, reason = self.strict_candidate_allowed(symbol, episode_id, foot_low, cfg)
        if not ok:
            return False, reason
        cid = str(candidate_id or "")
        if not cid:
            return False, "strict_episode_missing_candidate"
        inflight = str(self.strict_signal_inflight.get(symbol) or "")
        if inflight:
            return False, "strict_episode_signal_inflight"
        row = self._strict_episode_row(symbol, episode_id)
        assert row is not None
        if str(row.get("last_emitted_candidate_id") or "") == cid:
            return False, "strict_episode_candidate_consumed"
        row["last_emitted_foot_low"] = float(foot_low)
        row["last_emitted_candidate_id"] = cid
        emitted = [
            dict(item) for item in (row.get("emitted_candidates") or [])
            if isinstance(item, dict) and str(item.get("candidate_id") or "")
        ]
        if not any(str(item.get("candidate_id") or "") == cid for item in emitted):
            emitted.append({"candidate_id": cid, "foot_low": float(foot_low)})
        row["emitted_candidates"] = emitted[-16:]
        row["awaiting_lower_foot"] = False
        row["updated_ts"] = time.time()
        self.strict_signal_inflight[symbol] = cid
        return True, ""

    def release_strict_candidate(self, symbol: str, candidate_id: str) -> None:
        cid = str(candidate_id or "")
        if cid and str(self.strict_signal_inflight.get(symbol) or "") == cid:
            self.strict_signal_inflight.pop(symbol, None)

    def snapshot_strict_emit_state(
        self, symbol: str, episode_id: str,
    ) -> dict | None:
        """占位前留一份发射字段的原像，供信号最终没入队时精确回滚。"""
        row = self._strict_episode_row(symbol, episode_id)
        if not row:
            return None
        return {
            "last_emitted_foot_low": row.get("last_emitted_foot_low"),
            "last_emitted_candidate_id": row.get("last_emitted_candidate_id"),
            "emitted_candidates": [
                dict(item) for item in (row.get("emitted_candidates") or [])
                if isinstance(item, dict)
            ],
            "awaiting_lower_foot": row.get("awaiting_lower_foot"),
        }

    def restore_strict_emit_state(
        self, symbol: str, episode_id: str, snapshot: dict | None,
        candidate_id: str,
    ) -> bool:
        """撤销 reserve 对 episode 行的写入。

        占位成功但信号没能进 Executor（队列满、落库失败）时必须回滚，否则这个脚
        被白算成「已发射」，同价位要等再跌一档才能重发。只在该候选仍是最后占位者
        时才回滚，避免盖掉后来的候选。
        """
        if not isinstance(snapshot, dict):
            return False
        cid = str(candidate_id or "")
        row = self._strict_episode_row(symbol, episode_id)
        if not row or not cid:
            return False
        if str(row.get("last_emitted_candidate_id") or "") != cid:
            return False
        row["last_emitted_foot_low"] = float(
            snapshot.get("last_emitted_foot_low") or 0.0
        )
        row["last_emitted_candidate_id"] = str(
            snapshot.get("last_emitted_candidate_id") or ""
        )
        row["emitted_candidates"] = [
            dict(item) for item in (snapshot.get("emitted_candidates") or [])
            if isinstance(item, dict)
        ]
        row["awaiting_lower_foot"] = bool(snapshot.get("awaiting_lower_foot"))
        row["updated_ts"] = time.time()
        return True

    def strict_reserved_candidate_allowed(
        self, symbol: str, episode_id: str, candidate_id: str, cfg,
    ) -> tuple[bool, str]:
        """Executor 二次校验：候选必须仍是 Engine 刚占位的那一个。"""
        row = self._strict_episode_row(symbol, episode_id)
        if not row or not bool(row.get("latched")):
            return False, "strict_episode_stale"
        max_entries = int(getattr(cfg, "live_amp_strict_max_entries", 2) or 2)
        if int(row.get("actual_open_count") or 0) >= max_entries:
            return False, "strict_episode_open_cap"
        cid = str(candidate_id or "")
        if not cid or str(self.strict_signal_inflight.get(symbol) or "") != cid:
            return False, "strict_episode_reservation_lost"
        if str(row.get("last_emitted_candidate_id") or "") != cid:
            return False, "strict_episode_candidate_mismatch"
        return True, ""

    def record_recovered_strict_fill(self, symbol: str, candidate_id: str) -> bool:
        """启动对账补记极端窗口：交易所已成交，本地尚未 record_entry 就崩溃。

        只认 OMS 候选与持久化的最后已发脚完全相同；不匹配时 fail-closed 不猜。
        返回值表示候选归属是否可信；重复恢复返回 True，但不会重复计数。
        """
        cid = str(candidate_id or "")
        if not cid:
            return False
        candidates: list[dict] = []
        active = self._strict_episode_row(symbol, "")
        if active and bool(active.get("latched")):
            candidates.append(active)
        candidates.extend(
            reversed([
                item for item in self.strict_drop_episode_tombstones.get(symbol, [])
                if isinstance(item, dict)
            ])
        )
        row = None
        matched_foot_low = 0.0
        for item in candidates:
            emitted = [
                emitted_item
                for emitted_item in (item.get("emitted_candidates") or [])
                if isinstance(emitted_item, dict)
            ]
            match = next(
                (
                    emitted_item for emitted_item in emitted
                    if cid == str(emitted_item.get("candidate_id") or "")
                ),
                None,
            )
            if match is not None:
                row = item
                matched_foot_low = float(match.get("foot_low") or 0.0)
                break
            # 兼容修复前已落盘的单候选行。
            if cid == str(item.get("last_emitted_candidate_id") or ""):
                row = item
                matched_foot_low = float(item.get("last_emitted_foot_low") or 0.0)
                break
        if row is None:
            return False
        opened = [str(x) for x in (row.get("opened_candidate_ids") or []) if x]
        if cid in opened:
            return True
        row["actual_open_count"] = int(row.get("actual_open_count") or 0) + 1
        opened.append(cid)
        row["opened_candidate_ids"] = opened[-16:]
        row["last_open_foot_low"] = float(
            matched_foot_low or row.get("last_open_foot_low") or 0.0
        )
        row["updated_ts"] = time.time()
        return True

    def record_entry(
        self, symbol: str, entry_price: float, *, candidate_id: str = "",
        strict_episode_id: str = "", strict_foot_low: float = 0.0,
    ) -> None:
        """开仓成功后调用：保留最近开仓价诊断值和组合风险时间戳。"""
        if entry_price and entry_price > 0:
            self.last_entry_price[symbol] = float(entry_price)
        now = time.time()
        window = 86400.0
        ts_list = [t for t in self.recent_entry_ts.get(symbol, []) if now - t < window]
        ts_list.append(now)
        self.recent_entry_ts[symbol] = ts_list
        self.portfolio_entry_ts_s.append(now)
        eid = str(strict_episode_id or "")
        cid = str(candidate_id or "")
        if eid:
            row = self._strict_episode_row(symbol, eid)
            if row and bool(row.get("latched")):
                opened = [str(x) for x in (row.get("opened_candidate_ids") or []) if x]
                if not cid or cid not in opened:
                    row["actual_open_count"] = int(row.get("actual_open_count") or 0) + 1
                    if cid:
                        opened.append(cid)
                        row["opened_candidate_ids"] = opened[-16:]
                row["last_open_foot_low"] = float(
                    strict_foot_low or row.get("last_emitted_foot_low") or 0.0
                )
                row["updated_ts"] = now
            elif cid:
                # episode 已结束时，成交仍要记到墓碑，避免开仓上限被迟到 fill 绕过。
                self.record_recovered_strict_fill(symbol, cid)

    # ── 持仓持久化 ─────────────────────────────────────────────

    def save_positions(self) -> bool:
        """将当前 positions + R45 per-coin 风控状态写入 JSON，供崩溃恢复"""
        self.maybe_reset_daily()
        os.makedirs(_DATA_DIR, exist_ok=True)
        data = {
            "_r45_risk": {
                "loss_streak": dict(self.loss_streak),
                "cb_until": dict(self.cb_until),
                "post_hs_until": dict(self.post_hs_until),
                "hard_cd_until": dict(self.hard_cd_until),
                "last_entry_price": dict(self.last_entry_price),
                "fourth_entry_restricted_until": {
                    symbol: end for symbol, end in self.fourth_entry_restricted_until.items() if end > time.time()
                },
                "fourth_entry_restricted_symbols": sorted(
                    sym for sym in self.fourth_entry_restricted_until if self.fourth_entry_restricted(sym)
                ),
                "breadth_ladder": {
                    "armed": bool((self.breadth_ladder or {}).get("armed")),
                    "symbols": _breadth_ladder_symbols_for_disk(self.breadth_ladder),
                },
                "recent_entry_ts": {k: list(v) for k, v in self.recent_entry_ts.items()},
                "recent_stop_ts": {k: list(v) for k, v in self.recent_stop_ts.items()},
                "reentry_close_events": {
                    k: [
                        {"ts": float(ev.get("ts") or 0), "pnl_pct": float(ev.get("pnl_pct") or 0)}
                        for ev in (v or [])
                        if isinstance(ev, dict)
                    ]
                    for k, v in self.reentry_close_events.items()
                },
                "strict_drop_episodes": {
                    k: dict(v) for k, v in self.strict_drop_episodes.items()
                    if isinstance(v, dict) and v.get("episode_id")
                },
                "strict_drop_episode_tombstones": {
                    k: [dict(item) for item in v[-8:] if isinstance(item, dict)]
                    for k, v in self.strict_drop_episode_tombstones.items()
                    if isinstance(v, list) and v
                },
            },
            "_daily_stats": {
                "date": self.daily_reset_date,
                "loss_count": self.daily_loss_count,
                "loss_usdt": self.daily_loss_usdt,
                "win_count": self.daily_win_count,
                "total_count": self.daily_total_count,
                "realized_pnl_usdt": self.daily_realized_pnl,
                "max_loss_usdt": self.daily_max_loss,
            },
            "positions": {},
        }
        for sym, pos in self.positions.items():
            data["positions"][sym] = {
                "symbol": pos.symbol,
                "entry_price": pos.entry_price,
                "quantity_base": pos.quantity_base,
                "amount": pos.amount,
                "execution_method": pos.execution_method,
                "entry_type": pos.entry_type,
                "position_origin": pos.position_origin,
                "opened_at": pos.opened_at,
                "margin_committed_usdt": pos.margin_committed_usdt,
                "total_cost_usdt": pos.total_cost_usdt,
                "peak_price": pos.peak_price,
                "trailing_atr_pct": pos.trailing_atr_pct,
                "trailing_active": pos.trailing_active,
                "trailing_stop_price": pos.trailing_stop_price,
                "last_native_sl": pos.last_native_sl,
                "native_sl_order_id": pos.native_sl_order_id,
                "impact_score_A": float(getattr(pos, "impact_score_A", 0) or 0),
                "b_final": float(getattr(pos, "b_final", 0) or 0),
                "a_components": getattr(pos, "a_components", None) or {},
                "size_multiplier": pos.size_multiplier,
                "position_mult": pos.position_mult,
                "risk_template": pos.risk_template,
                "effective_leverage": pos.effective_leverage,
                "btc_assist_until_ms": pos.btc_assist_until_ms,
                "partial_close_done": bool(getattr(pos, "partial_close_done", False)),
                "partial_close_intent_key": str(
                    getattr(pos, "partial_close_intent_key", "") or ""
                ),
                "candidate_id": pos.candidate_id,
                **({"entry_rule": pos.entry_rule, "structure_floor": pos.structure_floor}
                   if getattr(pos, "entry_rule", "") else {}),
                "discovery_id": pos.discovery_id,
                "discovery_source": pos.discovery_source,
            }
        tmp = _POS_FILE + ".tmp"
        try:
            with open(tmp, "w") as f:
                json.dump(data, f, indent=2)
            os.replace(tmp, _POS_FILE)
            return True
        except Exception as e:
            _LOG.error(f"持仓元数据保存失败: {e}")
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except Exception:
                pass
            return False

    def load_saved_positions(self, cfg=None) -> dict[str, dict]:
        """读取上次保存的持仓元数据，返回 {symbol: {field: value}}。
        同时恢复 R45 风控状态。"""
        if not os.path.exists(_POS_FILE):
            return {}
        try:
            with open(_POS_FILE) as f:
                raw = json.load(f)
        except Exception:
            return {}
        # 恢复 R45 per-coin 风控状态（兼容旧格式：int → 空 dict）
        risk = raw.get("_r45_risk", {})
        ls = risk.get("loss_streak", {})
        self.loss_streak = ls if isinstance(ls, dict) else {}
        cb = risk.get("cb_until", {})
        self.cb_until = cb if isinstance(cb, dict) else {}
        ph = risk.get("post_hs_until", {})
        self.post_hs_until = ph if isinstance(ph, dict) else {}
        # R19③ 硬冷却（旧持久化文件无此字段时默认空，清洗为 int ms）
        hcd = risk.get("hard_cd_until", {})
        if isinstance(hcd, dict):
            cleaned_hcd: dict[str, int] = {}
            for k, v in hcd.items():
                try:
                    cleaned_hcd[k] = int(v)
                except (TypeError, ValueError):
                    continue
            self.hard_cd_until = cleaned_hcd
        else:
            self.hard_cd_until = {}
        # B+D 再开仓限制（新增字段，旧持久化文件无此字段时默认空）
        now = time.time()
        restrictions = risk.get("fourth_entry_restricted_until")
        if isinstance(restrictions, dict):
            self.fourth_entry_restricted_until = {
                sym: float(end) for sym, end in restrictions.items()
                if isinstance(end, (int, float)) and math.isfinite(end) and end > now
            }
        else:
            self.fourth_entry_restricted_until = {
                sym: now + _FOURTH_RESTRICTION_SECONDS
                for sym in (risk.get("fourth_entry_restricted_symbols") or []) if isinstance(sym, str)
            }
        lep = risk.get("last_entry_price", {})
        if isinstance(lep, dict):
            cleaned_lep: dict[str, float] = {}
            for k, v in lep.items():
                try:
                    cleaned_lep[k] = float(v)
                except (TypeError, ValueError):
                    continue
            self.last_entry_price = cleaned_lep
        else:
            self.last_entry_price = {}
        ladder = risk.get("breadth_ladder", {})
        if isinstance(ladder, dict) and isinstance(ladder.get("symbols"), dict):
            symbols: dict[str, dict] = {}
            for sym, row in ladder["symbols"].items():
                if not isinstance(row, dict):
                    continue
                try:
                    anchor = float(row.get("anchor") or 0)
                    n = int(row.get("n") or 0)
                except (TypeError, ValueError):
                    continue
                if anchor > 0 and n > 0:
                    kept = {"anchor": anchor, "n": n}
                    try:
                        noted = float(row.get("at") or 0)
                    except (TypeError, ValueError):
                        noted = 0.0
                    if noted > 0:
                        kept["at"] = noted
                    symbols[str(sym)] = kept
            armed = bool(ladder.get("armed")) or bool(symbols)
            self.breadth_ladder = {"armed": armed, "symbols": symbols}
        else:
            self.breadth_ladder = {"armed": False, "symbols": {}}
        ret = risk.get("recent_entry_ts", {})
        if isinstance(ret, dict):
            now = time.time()
            cleaned: dict[str, list[float]] = {}
            for k, v in ret.items():
                if isinstance(v, list):
                    lst = [float(t) for t in v if isinstance(t, (int, float)) and now - t < 86400.0]
                    if lst:
                        cleaned[k] = lst
            self.recent_entry_ts = cleaned
        else:
            self.recent_entry_ts = {}
        rst = risk.get("recent_stop_ts", {})
        if isinstance(rst, dict):
            now = time.time()
            cleaned2: dict[str, list[float]] = {}
            for k, v in rst.items():
                if isinstance(v, list):
                    # 保留最近 24h 的即可，超过窗口的都过期了
                    lst = [float(t) for t in v if isinstance(t, (int, float)) and now - t < 86400.0]
                    if lst:
                        cleaned2[k] = lst
            self.recent_stop_ts = cleaned2
        else:
            self.recent_stop_ts = {}
        rce = risk.get("reentry_close_events", {})
        if isinstance(rce, dict):
            now = time.time()
            window_h = float(
                getattr(cfg, "reentry_stack_window_h", 36) if cfg is not None else 36
            )
            keep_s = max(window_h, 1.0) * 3600.0 * 2.0
            cleaned_rce: dict[str, list[dict]] = {}
            for k, v in rce.items():
                if not isinstance(v, list):
                    continue
                lst = []
                for ev in v:
                    if not isinstance(ev, dict):
                        continue
                    try:
                        ts = float(ev.get("ts") or 0)
                        pct = float(ev.get("pnl_pct"))
                    except (TypeError, ValueError):
                        continue
                    if ts > 0 and now - ts <= keep_s:
                        lst.append({"ts": ts, "pnl_pct": pct})
                if lst:
                    cleaned_rce[k] = lst[-32:]
            self.reentry_close_events = cleaned_rce
        else:
            self.reentry_close_events = {}
        def _clean_emitted_candidates(raw_items) -> list[dict]:
            cleaned_items: list[dict] = []
            if not isinstance(raw_items, list):
                return cleaned_items
            for item in raw_items:
                if not isinstance(item, dict):
                    continue
                cid = str(item.get("candidate_id") or "")
                if not cid:
                    continue
                try:
                    foot_low = float(item.get("foot_low") or 0.0)
                except (TypeError, ValueError):
                    continue
                cleaned_items.append({"candidate_id": cid, "foot_low": foot_low})
            return cleaned_items[-16:]

        def _clean_strict_row(raw_row, *, tombstone: bool = False) -> dict | None:
            if not isinstance(raw_row, dict):
                return None
            eid = str(raw_row.get("episode_id") or "")
            if not eid:
                return None
            try:
                updated = float(raw_row.get("updated_ts") or 0.0)
                latched_ts = float(raw_row.get("latched_ts") or 0.0)
                return {
                    "episode_id": eid,
                    "latched": False if tombstone else bool(raw_row.get("latched")),
                    "latched_ts": latched_ts,
                    "last_high_amp_ts": float(
                        raw_row.get("last_high_amp_ts") or latched_ts
                    ),
                    "last_observed_ts": float(
                        raw_row.get("last_observed_ts") or latched_ts
                    ),
                    "episode_low": float(
                        raw_row.get("episode_low")
                        or raw_row.get("last_open_foot_low")
                        or raw_row.get("last_emitted_foot_low")
                        or 0.0
                    ),
                    "max_amp": float(raw_row.get("max_amp") or 0.0),
                    "last_emitted_foot_low": float(
                        raw_row.get("last_emitted_foot_low") or 0.0
                    ),
                    "last_emitted_candidate_id": str(
                        raw_row.get("last_emitted_candidate_id") or ""
                    ),
                    "emitted_candidates": _clean_emitted_candidates(
                        raw_row.get("emitted_candidates")
                    ),
                    "last_open_foot_low": float(
                        raw_row.get("last_open_foot_low") or 0.0
                    ),
                    "actual_open_count": max(
                        0, int(raw_row.get("actual_open_count") or 0)
                    ),
                    "opened_candidate_ids": [
                        str(x) for x in (raw_row.get("opened_candidate_ids") or []) if x
                    ][-16:],
                    "awaiting_lower_foot": bool(raw_row.get("awaiting_lower_foot")),
                    "last_exit_ts": float(raw_row.get("last_exit_ts") or 0.0),
                    "ended_ts": float(raw_row.get("ended_ts") or 0.0),
                    "updated_ts": updated or time.time(),
                }
            except (TypeError, ValueError):
                return None

        sde = risk.get("strict_drop_episodes", {})
        if isinstance(sde, dict):
            cleaned_sde: dict[str, dict] = {}
            for symbol, raw_row in sde.items():
                cleaned_row = _clean_strict_row(raw_row)
                if cleaned_row is not None and bool(cleaned_row.get("latched")):
                    cleaned_sde[str(symbol)] = cleaned_row
            self.strict_drop_episodes = cleaned_sde
        else:
            self.strict_drop_episodes = {}
        raw_tombstones = risk.get("strict_drop_episode_tombstones", {})
        cleaned_tombstones: dict[str, list[dict]] = {}
        if isinstance(raw_tombstones, dict):
            for symbol, rows in raw_tombstones.items():
                if not isinstance(rows, list):
                    continue
                cleaned_rows = [
                    cleaned for raw_row in rows
                    if (cleaned := _clean_strict_row(raw_row, tombstone=True)) is not None
                ][-8:]
                if cleaned_rows:
                    cleaned_tombstones[str(symbol)] = cleaned_rows
        self.strict_drop_episode_tombstones = cleaned_tombstones
        daily = raw.get("_daily_stats", {})
        if isinstance(daily, dict):
            import datetime as _dt
            today = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%d")
            if str(daily.get("date") or "") == today:
                self.daily_reset_date = today
                try:
                    self.daily_loss_count = int(daily.get("loss_count") or 0)
                    self.daily_loss_usdt = float(daily.get("loss_usdt") or 0)
                    self.daily_win_count = int(daily.get("win_count") or 0)
                    self.daily_total_count = int(daily.get("total_count") or 0)
                    self.daily_realized_pnl = float(daily.get("realized_pnl_usdt") or 0)
                    self.daily_max_loss = float(daily.get("max_loss_usdt") or 0)
                except (TypeError, ValueError):
                    _LOG.warning("当日统计持久化字段格式无效，按 0 恢复")
                    self.daily_reset_date = ""
                    self.maybe_reset_daily()
            else:
                self.daily_reset_date = ""
                self.maybe_reset_daily()
        # 兼容新旧格式
        return raw.get("positions", raw)

    # ── R45 风控回写（per-coin）──────────────────────────────
    def record_exit(self, symbol: str, pnl_usdt: float, exit_reason: str, cfg,
                    pnl_pct: float | None = None) -> None:
        """平仓后更新该币的 R45 风控状态 (loss_streak / cb / post_hs / 再开加档)

        只要亏损就计入连亏，不区分 hard_stop / trailing_stop。
        盈利则重置连亏计数。贤者时间仅 hard_stop 触发。
        再开加档认价格 pnl_pct（-0.02 = -2%）；未传入则不加档。
        """
        now_ms = int(time.time() * 1000)

        strict_row = self.strict_drop_episodes.get(symbol)
        if isinstance(strict_row, dict) and bool(strict_row.get("latched")):
            if float(strict_row.get("last_open_foot_low") or 0.0) > 0:
                strict_row["awaiting_lower_foot"] = True
                strict_row["last_exit_ts"] = time.time()
                strict_row["updated_ts"] = time.time()

        if pnl_pct is not None:
            try:
                self._append_reentry_close(symbol, float(pnl_pct), cfg)
            except (TypeError, ValueError):
                pass

        if pnl_usdt < 0:
            streak = self.loss_streak.get(symbol, 0) + 1
            self.loss_streak[symbol] = streak
            _LOG.info(f"[{symbol}] 连亏+1 → {streak}/{cfg.cb_losses} | 原因:{exit_reason} | 亏损:{pnl_usdt:.2f}U")

            # ── R19③ 绝对硬冷却：任何亏损平仓即拉黑同币 N ms（无评分豁免，直接堵连环接刀）──
            hard_ms = getattr(cfg, "hard_cooldown_ms", 0) or 0
            if hard_ms > 0:
                self.hard_cd_until[symbol] = now_ms + hard_ms
                _LOG.warning(
                    f"[{symbol}] R19 硬冷却触发: 亏损平仓, "
                    f"禁止入场至 {hard_ms // 60000} 分钟后（绝对，无评分豁免）"
                )
            if cfg.cb_losses > 0 and streak >= cfg.cb_losses:
                self.cb_until[symbol] = now_ms + cfg.cb_cooldown_ms
                _LOG.warning(
                    f"[{symbol}] R45 小黑屋触发: 连亏{streak}次, "
                    f"禁止入场至 {cfg.cb_cooldown_ms // 60000} 分钟后"
                )

            # ── 快速小黑屋（方案 D）: 短时连亏触发临时锁仓 ───
            q_thr = getattr(cfg, "quick_cb_threshold", 0) or 0
            q_win = getattr(cfg, "quick_cb_window_sec", 0) or 0
            q_cd = getattr(cfg, "quick_cb_cooldown_sec", 0) or 0
            if q_thr > 0 and q_win > 0 and q_cd > 0:
                now_sec = time.time()
                ts_list = [t for t in self.recent_stop_ts.get(symbol, []) if now_sec - t < q_win]
                ts_list.append(now_sec)
                self.recent_stop_ts[symbol] = ts_list
                if len(ts_list) >= q_thr:
                    new_until = now_ms + q_cd * 1000
                    old_until = self.cb_until.get(symbol, 0)
                    if new_until > old_until:
                        self.cb_until[symbol] = new_until
                        _LOG.warning(
                            f"[{symbol}] ⚡快速小黑屋触发: {q_win // 60}min 内止损 {len(ts_list)} 次, "
                            f"禁止入场 {q_cd // 60} 分钟"
                        )
        else:
            self.loss_streak[symbol] = 0
            # 盈利清零快速止损窗口（连败被盈利打断就重置）
            self.recent_stop_ts.pop(symbol, None)

        if exit_reason == "hard_stop" and cfg.post_hs_guard_ms > 0:
            self.post_hs_until[symbol] = now_ms + cfg.post_hs_guard_ms
            _LOG.info(f"[{symbol}] R45 贤者时间激活: {cfg.post_hs_guard_ms // 60000} 分钟")

        self.save_positions()
