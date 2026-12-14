/** 展示用基础币：TAG/USDT:USDT → TAG */
export function symbolBase(symbol: string | null | undefined): string {
  return String(symbol || "").replace("/USDT:USDT", "").replace(/\/USDT$/i, "").trim();
}

/** 币安 U 本位合约 K 线（中文站）。解不出基础币则返回空。 */
export function binanceFuturesChartUrl(symbol: string | null | undefined): string | null {
  const base = symbolBase(symbol).toUpperCase();
  if (!base || !/^[A-Z0-9]+$/.test(base)) return null;
  return `https://www.binance.com/zh-CN/futures/${base}USDT`;
}

export function pct(v: number | null | undefined, digits = 2): string {
  if (v === null || v === undefined) return "—";
  return `${(v * 100).toFixed(digits)}%`;
}

export function num(v: number | null | undefined, digits = 2): string {
  if (v === null || v === undefined) return "—";
  return v.toFixed(digits);
}

/** 价格：BTC 这种大价位不拖小数；山寨去掉末尾 0。 */
export function px(v: number | null | undefined): string {
  if (v === null || v === undefined || !Number.isFinite(v)) return "—";
  const abs = Math.abs(v);
  let digits = 6;
  if (abs >= 100) digits = 0;
  else if (abs >= 1) digits = 2;
  else if (abs >= 0.1) digits = 4;
  else if (abs >= 0.01) digits = 5;
  if (digits === 0) return String(Math.round(v));
  return v.toFixed(digits).replace(/\.?0+$/, "");
}

export function time(ts: number | null | undefined): string {
  if (!ts) return "—";
  const d = new Date(ts * 1000);
  return d.toLocaleString("zh-CN", { hour12: false });
}

/** 金额（USDT），带正负号与颜色由调用方处理 */
export function usd(v: number | null | undefined, digits = 2): string {
  if (v === null || v === undefined) return "—";
  const s = v.toFixed(digits);
  return v > 0 ? `+${s}` : s;
}

/** 秒 → 人类可读时长（如 3h12m / 45m / 30s） */
export function dur(seconds: number | null | undefined): string {
  if (seconds === null || seconds === undefined || seconds < 0) return "—";
  const s = Math.floor(seconds);
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m`;
  const h = Math.floor(m / 60);
  const rm = m % 60;
  if (h < 24) return rm ? `${h}h${rm}m` : `${h}h`;
  const d = Math.floor(h / 24);
  return `${d}d${h % 24}h`;
}

/** 未来时间戳(ms) → 剩余时长；已过期返回空 */
export function remainMs(untilMs: number | null | undefined): string {
  if (!untilMs) return "";
  const left = untilMs - Date.now();
  if (left <= 0) return "";
  return dur(left / 1000);
}

/** 收益颜色：正绿负红 */
export function retTone(v: number | null | undefined): string {
  if (v === null || v === undefined) return "text-slate-500";
  if (v > 0) return "text-status-ok";
  if (v < 0) return "text-status-bad";
  return "text-slate-400";
}

const STRATEGY_LABELS: Record<string, string> = {
  r45: "R45",
  radar: "雷达",
  all: "全部",
};

const REJECT_STAGE_LABELS: Record<string, string> = {
  left_score: "左脚",
  left_foot: "左脚",
  right_foot: "右脚",
  confirmed: "确认",
  anchor: "锚定",
  btc_assist: "BTC辅助",
  data_quality: "数据",
  double_bottom: "双底",
  engine_removed: "引擎",
  episode_reset: "重置",
  signal_queue: "队列",
  micro_flow5_gate: "微观5秒买盘门",
  micro_fake_flip_gate: "微观假翻正门",
  micro_input_valid_gate: "微观脏帧门",
};

const REJECT_REASON_LABELS: Record<string, string> = {
  anchor_broken_deep: "锚破深跌",
  anchor_broken: "锚破",
  v4_below_min: "旧V4不足(历史)",
  below_a_min: "A不足",
  below_a_min_amp_strict: "高振幅A不足",
  below_b_min: "B不足",
  below_b_min_amp_strict: "高振幅B不足",
  pre_left_not_liq: "非清算失衡",
  trap_hit: "陷阱",
  timeout: "超时",
  empty_left_volume: "左量空",
  invalid_state: "状态异常",
  invalid_anchor: "锚无效",
  right_volume_too_high: "缩量未过",
  below_min: "未达标",
  gap: "缺口",
  no_window: "无窗口",
  not_w_bottom: "非W底",
  signal_queue_full: "队列满",
  state_machine_reset: "状态重置",
  watchlist_removed: "移出池",
  // 微观门拒因（库内英文码 → 展示中文）
  buy5_below_min: "5秒买盘偏弱",
  imb5_below_min: "5秒失衡偏弱",
  strong5_but_fade_neg_and_buy60_weak: "5秒虽强但衰减为负且60秒买盘仍弱",
  metrics_unavailable: "微观指标缺失",
  input_invalid: "微观帧无效",
  // 常见英文拒因/事件
  warmup_pool: "预热池",
  crash_pool: "急跌池",
  warmup_to_crash: "预热升急跌",
  selection_removed: "选币移除",
  fixed_35_15_membership_changed: "双池成员变更",
  minute_volume_ratio_below_minimum: "分钟量比不足",
  flush_skip: "跳过清算型缩量",
  flush_core_and_volume_gate_passed: "清算核+量门已过",
  confirmation_window_expired: "确认窗过期",
  sell_pressure_efficiency_dropped: "卖压效率回落",
  sell_exhaustion_not_reached: "卖压未衰竭",
  delta_flip_not_confirmed: "买盘翻转未确认",
  rejected_episode_continued_without_signal: "拒后旁路续观无信号",
  entry_maker: "Maker入场",
  entry_ioc: "IOC入场",
  maker: "Maker",
  ioc: "IOC",
  interrupted: "中断",
  started: "已开始",
  protective_stop: "保护止损",
  trailing_stop: "追踪止盈",
  px_atr_trail: "现价ATR",
  hard_stop: "硬止损",
  micro_peak_tp: "微峰止盈",
  tp: "止盈",
  stop: "硬止损",
  max_hold: "超时平仓",
  external_close: "外部平仓",
  position_close: "主动平仓",
};

const rejectLabels: Record<string, string> = {
  "(taken/无拒因)": "已放行",
  "(passed/无拒因)": "已放行",
  "(admitted/无拒因)": "已放行",
  breadth_gate: "广度门",
  rel_strength: "相对强度",
  data_quality: "数据质量",
  "data_quality:gap": "数据·缺口",
  mid_drop_skip: "中段回撤",
  decline_band: "缓跌带",
  btc_grind: "BTC慢磨",
  hour_filter: "时段过滤",
  btc_assist_no_window: "无BTC窗",
  confirm_hold: "确认未扛住",
  trap: "陷阱",
};

function simplifyRejectToken(token: string): string {
  if (REJECT_REASON_LABELS[token]) return REJECT_REASON_LABELS[token];
  if (token.startsWith("anchor_broken")) return "锚破";
  if (token.endsWith("_timeout")) return "超时";
  if (token.endsWith(":timeout")) return "超时";
  return token
    .replace(/^anchor_broken_deep$/, "锚破深跌")
    .replace(/^anchor_broken$/, "锚破")
    .replace(/_/g, " ");
}

export function strategyLabel(strategyId: string | null | undefined): string {
  const key = (strategyId || "").trim().toLowerCase();
  return STRATEGY_LABELS[key] || key || "—";
}

export function rejectLabel(key: string): string {
  if (!key) return "—";
  if (rejectLabels[key]) return rejectLabels[key];
  if (key.startsWith("data_quality:")) {
    return `数据·${simplifyRejectToken(key.slice("data_quality:".length))}`;
  }
  if (key.startsWith("btc_assist:")) {
    const tail = key.slice("btc_assist:".length);
    return `BTC·${simplifyRejectToken(tail)}`;
  }
  const colon = key.indexOf(":");
  if (colon > 0) {
    const stage = key.slice(0, colon);
    const reason = key.slice(colon + 1);
    const stageLabel =
      REJECT_STAGE_LABELS[stage] ||
      FUNNEL_STAGE_LABELS[stage] ||
      stage.replace(/_/g, " ");
    const reasonLabel = simplifyRejectToken(reason);
    return `${stageLabel}·${reasonLabel}`;
  }
  return simplifyRejectToken(key);
}

/** 从 metrics_json 读取入场价相对最低价距离（各策略统一口径）。 */
export function candidateBottomDistance(row: {
  signal_price?: number | null;
  signal_px?: number | null;
  metrics_json?: Record<string, unknown> | string | null;
}): number | null {
  const raw = row.metrics_json;
  let metrics: Record<string, unknown> = {};
  if (raw && typeof raw === "object") metrics = raw;
  else if (typeof raw === "string" && raw) {
    try { metrics = JSON.parse(raw) as Record<string, unknown>; } catch { /* ignore */ }
  }
  const direct = metrics.bottom_distance ?? metrics.distance_from_session_low;
  if (typeof direct === "number" && Number.isFinite(direct)) return direct;
  const episodeLow = metrics.episode_low;
  const signalPx = row.signal_price ?? row.signal_px;
  if (typeof episodeLow === "number" && episodeLow > 0 && typeof signalPx === "number" && signalPx > 0) {
    return signalPx / episodeLow - 1.0;
  }
  const refLow = metrics.reference_low;
  if (typeof refLow === "number" && refLow > 0 && typeof signalPx === "number" && signalPx > 0) {
    return signalPx / refLow - 1.0;
  }
  return null;
}

const FUNNEL_STAGE_LABELS: Record<string, string> = {
  pool_entered: "入池",
  pool_promoted: "池晋升",
  pool_exited: "池退出",
  actual_pool_entered: "实盘入池",
  actual_pool_exited: "实盘出池",
  shadow_pool_entered: "影子入池",
  shadow_pool_exited: "影子出池",
  candidate_recorded: "候选落库",
  radar_admitted: "雷达纳入",
  left_score: "左脚判定",
  left_foot: "左脚锚定",
  right_foot: "右脚回踩",
  confirmed: "确认关卡",
  volume_shrink: "缩量",
  buy_ratio: "买盘",
  max_bounce: "防追涨",
  confirm_hold: "确认扛住",
  shadow_pre_left: "影子pre_left",
  shadow_impact_A: "影子A(旁路)",
  shadow_b_gate: "影子B(旁路)",
  shadow_trap: "陷阱检测",
  live_abs_b_gate: "入场确认",
  live_abs_a_gate: "入场冲击判定",
  episode_reset: "回合重置",
  reanchor: "重锚",
  engine_started: "引擎启动",
  engine_removed: "引擎移除",
  signal_emitted: "信号发射",
  signal_queue: "信号队列",
  data_quality: "数据质量",
  double_bottom: "双底",
  btc_assist: "BTC辅助",
  order_acked: "订单确认",
  position_opened: "开仓",
  position_exit: "平仓",
  portfolio_risk: "组合风控",
  executor_risk: "执行风控",
  liquidity: "盘口流动性",
  order_intent: "OMS意图",
  order_submitted: "订单提交",
  radar: "雷达",
  minute_coverage_incomplete: "分钟覆盖不完整",
  volume_gate_rejected: "分钟量门拒绝",
  flush_armed: "清算触发",
  sell_exhausted: "卖压衰竭",
  delta_flip_failed: "买盘翻转失败",
  expired: "确认窗口过期",
  counterfactual_right_foot_confirmed: "旁路右脚确认",
  micro_flow5_gate: "微观5秒买盘门",
  micro_fake_flip_gate: "微观假翻正门",
  micro_input_valid_gate: "微观脏帧门",
};

const FUNNEL_DECISION_LABELS: Record<string, string> = {
  observed: "观测",
  admitted: "准入",
  passed: "通过",
  shadow: "影子",
  closed: "关闭",
  rejected: "拒绝",
  emitted: "发射",
  paper_trading: "模拟",
  dry_run: "模拟",
  taken: "放行",
  opened: "已开",
  acked: "已确认",
  created: "已创建",
  submitting: "提交中",
  filled: "已成交",
  failed: "失败",
  expired: "过期",
  armed: "已触发",
};

export function funnelStageLabel(stage: string | null | undefined): string {
  const key = (stage || "").trim();
  if (!key) return "—";
  return FUNNEL_STAGE_LABELS[key] || REJECT_STAGE_LABELS[key] || key.replace(/_/g, " ");
}

export function funnelDecisionLabel(decision: string | null | undefined): string {
  const key = (decision || "").trim();
  if (!key) return "—";
  return FUNNEL_DECISION_LABELS[key] || key.replace(/_/g, " ");
}

/** 微观帧原因 / 引擎阶段 / 平仓原因（与漏斗 stage 共用词典）。 */
export function frameReasonLabel(reason: string | null | undefined): string {
  const key = (reason || "").trim();
  if (!key) return "—";
  const norm = key.replace(/\s+/g, "_").toLowerCase();
  const extra: Record<string, string> = {
    periodic: "周期采样",
    stream_gap: "流缺口",
    signal_confirmed: "信号确认",
    signal_queue_rejected: "队列拒绝",
    confirm_hold_started: "开始扛住",
    confirm_hold_interrupted: "扛住中断",
    state_reset: "状态重置",
    pool_entered: "入池",
    pool_exited: "出池",
  };
  return (
    FUNNEL_STAGE_LABELS[key]
    || FUNNEL_STAGE_LABELS[norm]
    || REJECT_STAGE_LABELS[key]
    || REJECT_STAGE_LABELS[norm]
    || REJECT_REASON_LABELS[key]
    || REJECT_REASON_LABELS[norm]
    || extra[key]
    || extra[norm]
    || key.replace(/_/g, " ")
  );
}

export function engineStageLabel(stage: string | null | undefined): string {
  const key = (stage || "").trim().toUpperCase();
  const map: Record<string, string> = {
    IDLE: "空闲",
    LEFT_FOOT: "左脚",
    RIGHT_FOOT: "右脚",
    CONFIRMED: "确认",
  };
  return map[key] || frameReasonLabel(stage);
}

export function poolMembershipLabel(pool: string | null | undefined): string {
  const key = (pool || "").trim().toLowerCase();
  if (key === "actual") return "实盘";
  if (key === "shadow_only") return "影子";
  return pool || "—";
}

const WALL_KIND_LABELS: Record<string, string> = {
  appeared: "出现",
  pulled: "撤掉",
  eaten: "被吃",
  flicker: "闪挂",
  iceberg: "冰山",
  layering: "多层",
  bait_confirmed: "引诱成立",
  bait_failed: "引诱未成",
};

export function wallDepthModeLabel(mode: string | null | undefined): string {
  const key = String(mode || "").trim();
  if (key === "incremental") return "增量";
  if (key === "none") return "未订";
  if (key === "batch") return "整表";
  return key || "未上报";
}

export function wallTransportLabel(role: string | null | undefined): string {
  const key = String(role || "").trim();
  if (key === "research_public") return "研究公开通道";
  return key || "通道未报";
}

export function wallSubscriptionLooksWrong(health: {
  running?: boolean;
  enabled?: boolean;
  depth_subscription_mode?: string | null;
  transport_role?: string | null;
  observed_symbol_count?: number | null;
  subscribed_symbol_count?: number | null;
  unsubscribe_failures?: number | null;
}): boolean {
  if (Number(health.unsubscribe_failures ?? 0) > 0) return true;
  const running = Boolean(health.running && health.enabled);
  if (!running) return false;
  const mode = String(health.depth_subscription_mode || "").trim();
  if (mode !== "incremental") return true;
  const role = String(health.transport_role || "").trim();
  if (role && role !== "research_public") return true;
  const observed = Number(health.observed_symbol_count ?? 0);
  const subscribed = health.subscribed_symbol_count;
  if (
    typeof subscribed === "number"
    && Number.isFinite(subscribed)
    && observed > 0
    && subscribed !== observed
  ) {
    return true;
  }
  return false;
}

export function wallEventKindLabel(kind: string | null | undefined): string {
  const key = (kind || "").trim();
  return WALL_KIND_LABELS[key] || key || "—";
}

/** 研究 decision：正式值 emitted/paper_trading；兼容 dry_run/taken。 */
export function shadowPassed(decision: string | null | undefined): boolean {
  return decision === "emitted" || decision === "paper_trading" || decision === "dry_run" || decision === "taken";
}

export function shadowDecisionLabel(decision: string | null | undefined): string {
  if (!decision) return "—";
  if (decision === "rejected") return "拦";
  return funnelDecisionLabel(decision);
}
