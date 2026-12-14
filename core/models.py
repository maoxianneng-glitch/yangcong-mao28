"""
数据模型定义 — 所有跨模块共享的数据结构 (R45 版)
"""
from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional


class EngineStatus(str, Enum):
    IDLE       = "空闲等待"
    LEFT_FOOT  = "左脚锚定"
    RIGHT_FOOT = "右脚回踩"
    CONFIRMED  = "信号确认"


class NewLowLevel(str, Enum):
    ATL  = "⭐⭐⭐历史级"
    LOW90 = "⭐⭐  季度级"
    LOW30 = "⭐     月度级"
    DROP24H = "🔻   24h急跌"
    NONE = "—"


@dataclass
class CoinHistory:
    """Scanner 为每个币种维护的历史数据与评分"""
    symbol:       str
    ohlcv:        list          # 全部历史日线 [ts, o, h, l, c, v]
    atl:          float         # 历史最低价
    ath:          float         # 历史最高价
    low_90d:      float         # 近 90 天最低价
    high_90d:     float         # 近 90 天最高价
    low_30d:      float         # 近 30 天最低价
    vol_30d_avg:  float         # 近 30 天日均成交量
    vol_24h_usdt: float         # 当前 24h 成交额（USDT）
    funding_rate: float         # 当前资金费率
    pct_change_24h: float = 0.0  # 24h 涨跌幅（负值=下跌）
    score:        float = 0.0
    level:        NewLowLevel = NewLowLevel.NONE
    window_sec:   int = 45      # 动态窗口（由 config.window_for_volume 计算）
    low_7d:       float = 0.0   # R45: 近 7 天最低价（日线新低过滤用）
    ma20:         float = 0.0   # R45: 20 日均线（MA20 趋势惩罚用）
    # 费率历史（用于计算 funding delta）
    funding_history: list = field(default_factory=list)  # [(timestamp, rate), ...]


@dataclass
class EngineState:
    """Micro-Engine 为每个监控币维护的 R45 状态机实例"""
    symbol:       str
    status:       EngineStatus = EngineStatus.IDLE
    anchor_price: Optional[float] = None   # 左脚价格
    peak_price:   Optional[float] = None   # 左脚后反弹最高价
    left_vol:     Optional[float] = None   # 左脚时的窗口累计成交额
    left_time:    Optional[float] = None   # 左脚时间戳（unix 秒，与 episode_low_ts / trade_ts 同单位）
    current_price:float = 0.0
    retrace_pct:  Optional[float] = None   # 当前回踩幅度（%）
    cvd:          float = 0.0              # 窗口内主动买入额（USDT）
    cvd_ratio:    float = 0.0              # 主动买入占比（0~1）
    vol_spike:    float = 0.0              # 左脚放量倍数
    crash_depth:  float = 0.0              # 左脚跌幅
    impact_score_A: float = 0.0            # ABS：冲击分 A
    b_final: float = 0.0                   # ABS：买盘确认 B
    signal_strength_S: float = 0.0         # ABS：A×B 记录值（不作放行门槛）
    a_components: dict = field(default_factory=dict)  # A 分项拆解
    bounce_speed: float = 0.0              # R45: 反弹速度 (bounce_pct / elapsed_min)
    # 左脚锚定 v2：episode 追踪 + 重锚
    episode_low:    Optional[float] = None  # episode 内最低价（追踪真底）
    episode_low_ts: Optional[float] = None  # 最低价事件时间戳
    reanchor_count: int = 0                 # 本 episode 已重锚次数
    anchor0:        Optional[float] = None  # 本 episode 原始锚价（累计破幅基准）
    updated_at:   float = 0.0

    @property
    def score_components(self) -> dict:
        return dict(self.a_components or {})


@dataclass
class Position:
    """Executor 持有的单个持仓 (R45 版)"""
    symbol:          str
    side:            str   = "long"
    entry_price:     float = 0.0
    amount:          float = 0.0           # 实际成交数量（币本位）
    entry_type:      str   = "ioc"         # "maker" | "ioc"
    position_origin: str   = "strategy"    # strategy | manual | recovered | external
    current_price:   float = 0.0
    unrealized_pnl_pct: float = 0.0
    opened_at:       float = 0.0
    peak_price:      float = 0.0           # 持仓期间最高价
    trailing_active: bool  = False         # 移动止损是否已激活
    trailing_stop_price: float = 0.0       # 当前移动止损价
    trailing_atr_pct: float = 0.0          # 开仓时根据 ATR 算出的自适应回撤比例
    last_native_sl:  float = 0.0           # 上次更新到交易所的止损价
    native_sl_order_id: str = ""           # 当前交易所原生止损单 ID
    total_cost_usdt: float = 0.0           # 累计投入保证金（用于均价计算）
    impact_score_A:  float = 0.0           # 开仓时 A 分（记录/回溯）
    b_final:         float = 0.0           # 开仓时 B 分
    a_components:    dict  = field(default_factory=dict)  # A 分项拆解（记录/研究用）
    position_mult:   float = 1.0           # R45: 实际使用的仓位乘数
    risk_template:   str   = ""            # 入场时命中的专属风控模板（如 "flush"=急跌踩踏）；
                                            # executor 据此独立于 btc_r45_assist_enabled 开关授予窗口专属风控
    btc_assist_until_ms: int = 0           # BTC 辅助 R45：>0 且 now<=此值时用窗口内专属硬止损/峰值止盈；窗口结束交回原 trailing
    effective_leverage: float = 0.0        # 实际成功设置的杠杆（被币安风控降级时 < cfg.leverage；0=未填，按 cfg.leverage 处理）
    user_managed:    bool  = False         # Phase 1.6：一旦检测到用户手动调整止损，该币 trailing 交由用户，bot 不再自动上移
    partial_close_done: bool = False       # 本笔已自动/手动减过半，不再重复
    partial_close_intent_key: str = ""     # 未完成部分平仓的持久化幂等键；确认成交/明确拒绝后清空
    candidate_id:    str   = ""            # R45 状态机 episode id，供成交/退出结果闭环关联
    discovery_id:    str   = ""            # 本次入池发现 id；可关联多个 candidate episode
    discovery_source:str   = ""            # warmup_pool | crash_pool | warmup_promoted_to_crash

    entry_rule: str = ""
    structure_floor: float = 0.0

    # 正式名称属性。旧字段继续作为单一存储源，避免持仓恢复期间出现双值漂移。
    @property
    def quantity_base(self) -> float:
        return self.amount

    @quantity_base.setter
    def quantity_base(self, value: float) -> None:
        self.amount = value

    @property
    def execution_method(self) -> str:
        return self.entry_type

    @execution_method.setter
    def execution_method(self, value: str) -> None:
        self.entry_type = value

    @property
    def margin_committed_usdt(self) -> float:
        return self.total_cost_usdt

    @margin_committed_usdt.setter
    def margin_committed_usdt(self, value: float) -> None:
        self.total_cost_usdt = value

    @property
    def size_multiplier(self) -> float:
        return self.position_mult

    @size_multiplier.setter
    def size_multiplier(self, value: float) -> None:
        self.position_mult = value


_LEVEL_PRIORITY = {
    NewLowLevel.ATL:     0,
    NewLowLevel.LOW90:   1,
    NewLowLevel.LOW30:   2,
    NewLowLevel.DROP24H: 3,
    NewLowLevel.NONE:    4,
}


@dataclass
class Signal:
    """Micro-Engine 向 Executor 发送的开仓信号 (R45 版)"""
    symbol:       str
    trigger_price:float
    anchor_price: float
    cvd_ratio:    float
    level:        NewLowLevel
    created_at:   float
    vol_spike:    float = 0.0        # 左脚放量倍数（vs 24h 基线）
    crash_depth:  float = 0.0        # 左脚窗口内跌幅（0~1）
    position_mult:float = 1.0        # R45: 仓位乘数（基准1；可含 regime 减仓 / W底放大，已含硬上限 clamp）
    risk_template: str  = ""         # 入场时命中的专属风控模板（如 "flush"=急跌踩踏）
    btc_assist_until_ms: int = 0     # BTC 辅助 R45：下杀窗口结束时间(ms)，传给 Position 做窗口内专属风控
    drop_24h:     float = 0.0        # 信号确认时相对 24h 最高价的真实回撤，executor 再做跌幅封顶
    candidate_id: str = ""           # 研究 episode id；贯穿 engine → executor → OMS
    discovery_id: str = ""           # 本次池发现 id；同一 discovery 下允许有多次 candidate
    discovery_source: str = ""        # 池来源，不参与优先级和交易判断
    setup_type:   str = ""            # 形态标签：double_bottom 等；v_reversal 仅历史展示兼容
    entry_rule: str = ""
    structure_floor: float = 0.0
    radar_capture_id: str = ""
    entry_atr_pct: float = 0.0
    # ABS：A∧B（无 S 门槛）
    impact_score_A: float = 0.0
    b_final: float = 0.0
    signal_strength_S: float = 0.0  # 仅记录 A×B，不作放行门槛
    a_components: dict = field(default_factory=dict)
    # 高振幅急跌 episode：Executor 用于二次校验与真实成交计数。
    strict_episode_id: str = ""
    strict_foot_low: float = 0.0
    # 研究旁路：信号过门当刻的不可变证据。不参与排序、仓位或下单判断。
    gate_snapshot: dict = field(default_factory=dict)
    signal_micro_snapshot: dict = field(default_factory=dict)

    @property
    def created_ts_s(self) -> float:
        return self.created_at

    @created_ts_s.setter
    def created_ts_s(self, value: float) -> None:
        self.created_at = value

    @property
    def aggressive_buy_ratio(self) -> float:
        return self.cvd_ratio

    @property
    def volume_rate_multiple(self) -> float:
        return self.vol_spike

    @property
    def left_leg_drawdown_ratio(self) -> float:
        return self.crash_depth

    @property
    def size_multiplier(self) -> float:
        return self.position_mult

    @size_multiplier.setter
    def size_multiplier(self, value: float) -> None:
        self.position_mult = value

    @property
    def score_components(self) -> dict:
        return dict(self.a_components or {})

    @property
    def priority_key(self) -> tuple:
        """越小优先级越高：按 impact_score_A（缺省 0）→ 跌幅越深越优先。"""
        score = float(self.impact_score_A or 0.0)
        return (-score, -self.left_leg_drawdown_ratio)

    def __lt__(self, other: "Signal") -> bool:
        return self.priority_key < other.priority_key
