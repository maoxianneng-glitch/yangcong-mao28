import { useState, type ReactNode } from "react";
import { exchangeCrowdRead, leverageStructureRead, type ExchangeCrowdRead, type LeverageStructureRead } from "../lib/exchangeCrowdRead";
import { Badge, Disclosure } from "./ui";
import type { PaperMicroSnapshot } from "../types";

function flattenPaperMicroSnapshot(snap: PaperMicroSnapshot): PaperMicroSnapshot {
  if (snap.schema !== "paper_micro_event_v4") return snap;
  const grouped = [snap.timing, snap.structure, snap.flow, snap.book, snap.leverage_crowd]
    .filter((item): item is Record<string, unknown> => Boolean(item && typeof item === "object"));
  return {
    ...grouped.reduce<Record<string, unknown>>((acc, item) => ({ ...acc, ...item }), {}),
    ...snap,
    missing: Array.isArray(snap.quality?.missing) ? snap.quality.missing : snap.missing,
    input_valid: snap.quality?.input_valid ?? snap.input_valid,
    invalid_reason: snap.quality?.invalid_reason ?? snap.invalid_reason,
  };
}

type FieldDef = {
  key: keyof PaperMicroSnapshot | string;
  label: string;
  hint?: string;
  format: "pct" | "ratio" | "sec" | "ms" | "num" | "int" | "bool" | "text";
  digits?: number;
};

type GroupDef = {
  title: string;
  blurb: string;
  fields: FieldDef[];
  /** 开仓帧默认藏；跟拍/出场仍可看。 */
  hideOnOpen?: boolean;
};

const OPEN_KEEP_MISSING = new Set([
  "global_account_ls_delta_24h",
  "oi_change_24h_ratio",
  "time_from_low_s",
  "resistance_dist_ratio",
  "last_event_age_ms",
]);

const GROUPS: GroupDef[] = [
  {
    title: "时机",
    blurb: "离低点等多久；刚创低立刻抄，成交样本里更差",
    fields: [
      { key: "time_from_low_s", label: "距低点", format: "sec" },
      { key: "bounce_from_low_ratio", label: "距低点涨幅", hint: "开仓价相对本波低点", format: "pct", digits: 2 },
      { key: "confirm_delay_from_left_s", label: "左脚→开仓", format: "sec" },
      { key: "last_event_age_ms", label: "成交帧龄", hint: "太密更像还在砸", format: "ms" },
    ],
  },
  {
    title: "下杀力度",
    blurb: "同币内仍站得住：砸得越深、信号前跌得越多，1小时越好（只观察）",
    fields: [
      { key: "engine_crash_depth", label: "左脚跌深", format: "pct", digits: 2 },
      { key: "price_change_60s_ratio", label: "前60秒涨跌", format: "pct", digits: 2 },
      { key: "price_change_300s_ratio", label: "前5分钟涨跌", format: "pct", digits: 2 },
      { key: "crash_first_drop_3m", label: "首捕3分钟跌", format: "pct", digits: 2 },
      { key: "crash_first_to_entry_ratio", label: "比首捕价", hint: "负=比首次捕捉时更低", format: "pct", digits: 2 },
      { key: "trade_count_60s", label: "60秒成交笔", format: "int" },
    ],
  },
  {
    title: "结构",
    blurb: "本地高低点，不是盘口墙；只看相对距离，绝对价位不跨币比较",
    fields: [
      { key: "range_pos_ratio", label: "区间位置", hint: "0贴支撑 1贴阻力；同币内越低越好", format: "pct", digits: 0 },
      { key: "support_dist_ratio", label: "距支撑", format: "pct", digits: 2 },
      { key: "resistance_dist_ratio", label: "距阻力", format: "pct", digits: 2 },
      { key: "resistance_source", label: "阻力来源", format: "text" },
      { key: "crash_latest_drop_24h", label: "最新急跌24h", format: "pct", digits: 2 },
    ],
  },
  {
    title: "买盘 / CVD",
    blurb: "开仓瞬间分不开盈亏；跟拍才有用",
    hideOnOpen: true,
    fields: [
      { key: "aggressive_buy_5s_ratio", label: "5秒主动买", format: "pct", digits: 1 },
      { key: "aggressive_buy_60s_ratio", label: "60秒主动买", format: "pct", digits: 1 },
      { key: "cvd_notional_5s_usdt", label: "5秒CVD", format: "num", digits: 0 },
      { key: "cvd_notional_60s_usdt", label: "60秒CVD", format: "num", digits: 0 },
    ],
  },
  {
    title: "盘口",
    blurb: "开仓八成没采到；有 ok 才展开",
    fields: [
      { key: "book_status", label: "盘口状态", format: "text" },
      { key: "order_book_imbalance_top5_ratio", label: "盘口不平衡", hint: "正偏买", format: "ratio", digits: 3 },
      { key: "spread_ratio", label: "买卖价差", format: "pct", digits: 3 },
      { key: "bid_notional_top5_usdt", label: "买盘Top5额", format: "num", digits: 0 },
      { key: "ask_notional_top5_usdt", label: "卖盘Top5额", format: "num", digits: 0 },
    ],
  },
  {
    title: "挂单墙",
    blurb: "开仓帧墙摘要几乎全无效",
    fields: [
      { key: "wall_summary_valid", label: "墙摘要有效", format: "bool" },
      { key: "wall_bid_state", label: "买墙状态", format: "text" },
      { key: "wall_nearest_bid_distance_ratio", label: "最近买墙距离", format: "pct", digits: 2 },
      { key: "wall_bid_eat_share", label: "买墙吃占比", format: "pct", digits: 1 },
    ],
  },
  {
    title: "杠杆结构",
    blurb: "只看 24h 张数；短窗计分线未接线",
    fields: [
      { key: "oi_change_24h_ratio", label: "OI张数 24h变", format: "pct", digits: 1 },
      { key: "oi_24h_ago", label: "OI张数 24h前", format: "num", digits: 0 },
      { key: "oi_24h_current", label: "OI张数此刻", format: "num", digits: 0 },
      { key: "oi_d5m", label: "OI 5分变化", hint: "短窗旁注", format: "pct", digits: 2 },
      { key: "funding_rate_24h_ago", label: "资金费率 24h前", hint: "同币内正相关，只观察", format: "pct", digits: 4 },
    ],
  },
  {
    title: "多空情绪",
    blurb: "比值本身越高（多头越挤）同币内越差；24h变化同币内无信号",
    fields: [
      { key: "global_account_ls_ratio", label: "全局账户此刻", format: "ratio", digits: 3 },
      { key: "top_trader_account_ls_ratio", label: "大户账户此刻", format: "ratio", digits: 3 },
      { key: "global_long_share", label: "全局多仓账户占比", hint: "比值换算，不是新数据", format: "pct", digits: 1 },
      { key: "global_account_ls_delta_24h", label: "全局账户 24h变", format: "ratio", digits: 3 },
      { key: "global_account_ls_ratio_24h_ago", label: "全局账户 24h前", format: "ratio", digits: 3 },
      { key: "top_trader_account_ls_delta_24h", label: "大户账户 24h变", format: "ratio", digits: 3 },
      { key: "top_trader_position_ls_ratio", label: "大户持仓此刻", hint: "水平弱相关，不进分", format: "ratio", digits: 3 },
      { key: "crowd_all_required_complete_24h", label: "严格覆盖24h", format: "bool" },
    ],
  },
];

const OUTCOME_FIELDS: FieldDef[] = [
  { key: "forward_return_10s_ratio", label: "T+10收益", format: "pct", digits: 2 },
  { key: "forward_return_30s_ratio", label: "T+30收益", format: "pct", digits: 2 },
  { key: "forward_return_60s_ratio", label: "T+60收益", format: "pct", digits: 2 },
  { key: "forward_return_60s_atr", label: "T+60 / ATR", format: "ratio", digits: 2 },
  { key: "max_favorable_excursion_ratio", label: "MFE", format: "pct", digits: 2 },
  { key: "max_adverse_excursion_ratio", label: "MAE", format: "pct", digits: 2 },
  { key: "post_coverage_ratio", label: "后视覆盖", format: "pct", digits: 1 },
  { key: "post_max_missing_gap_s", label: "最大缺口", format: "sec" },
  { key: "restart_count", label: "续采重启数", format: "int" },
];

function flowLabel(v: unknown): string {
  const key = String(v || "");
  return (
    {
      delever: "去杠杆（过计分线）",
      add_leverage: "加仓接刀（过计分线）",
      below_bar: "幅度不够计分线",
      up: "增",
      down: "减",
      flat: "平",
      unknown: "缺",
      unresolved: "分不开",
      still_sell: "偏卖",
      still_buy: "偏买",
      mixed: "打架",
      pos: "正（净买入）",
      neg: "负（净卖出）",
      zero: "贴零",
      eaten_replenished_held: "吃后补单并守住",
      pulled_before_touch: "靠近前撤墙",
      eaten_and_not_held: "吃后未守住",
      mixed_or_unconfirmed: "混合/未确认",
      no_decided_bid_episode: "暂无已裁决买墙",
      cover_like: "更像平仓回补",
      new_long_like: "更像加仓",
      episode_low: "本波低点",
      anchor: "左脚锚",
      peak: "反弹高点",
      h24_max: "24小时高",
      micro_60s_low: "1分钟低",
      micro_60s_high: "1分钟高",
      micro_300s_low: "5分钟低",
      micro_300s_high: "5分钟高",
      bar5m_swing_low: "近1–2小时摆动低",
      bar5m_swing_high: "近1–2小时摆动高",
      prior_day_low: "昨低",
      prior_day_high: "昨高",
      day_swing_low: "近日摆动低",
      day_swing_high: "近日摆动高",
      low_7d: "7日低",
      low_30d: "30日低",
      high_90d: "90日高",
      ma20: "20日均线",
      atl: "历史低",
      ath: "历史高",
    }[key] || key || "—"
  );
}

/** 与 core/paper_shadow_micro.annotate_paper_flow_read 对齐；旧快照没有字段时前端现算。 */
export function paperFlowRead(snap: PaperMicroSnapshot | null | undefined): {
  summary: string;
  limit: string;
  dump_1m: string;
  rebound_5s: string;
  oi_dir: string;
  oi_vs_score_bar: string;
  liq_vs_stop: string;
} | null {
  if (!snap) return null;
  const oi5 = snap.oi_d5m == null ? Number.NaN : Number(snap.oi_d5m);
  const oi15 = snap.oi_d15m == null ? Number.NaN : Number(snap.oi_d15m);
  const has5 = Number.isFinite(oi5);
  const has15 = Number.isFinite(oi15);
  if (
    !has5 && !has15
    && snap.cvd_notional_60s_usdt == null
    && snap.aggressive_buy_60s_ratio == null
    && !snap.flow_summary_zh
  ) {
    return null;
  }
  const oiChg = has15 ? oi15 : has5 ? oi5 : null;
  const oiWindow = has15 ? "15m" : has5 ? "5m" : "";
  const bar = 0.02;
  let oiDir = "unknown";
  let oiBar = "unknown";
  if (oiChg == null) {
    oiDir = "unknown";
  } else if (oiChg <= -bar) {
    oiDir = "down";
    oiBar = "delever";
  } else if (oiChg >= bar) {
    oiDir = "up";
    oiBar = "add_leverage";
  } else if (oiChg < -0.001) {
    oiDir = "down";
    oiBar = "below_bar";
  } else if (oiChg > 0.001) {
    oiDir = "up";
    oiBar = "below_bar";
  } else {
    oiDir = "flat";
    oiBar = "below_bar";
  }
  const dump = windowSide(snap.aggressive_buy_60s_ratio, snap.cvd_notional_60s_usdt);
  const rebound = windowSide(snap.aggressive_buy_5s_ratio, snap.cvd_notional_5s_usdt);
  const dumpZh = {
    still_sell: "近1分钟仍偏主动卖",
    still_buy: "近1分钟已偏主动买",
    mixed: "近1分钟买卖打架",
    unknown: "近1分钟主动流缺",
  }[dump];
  const reboundZh = {
    still_sell: "近5秒仍偏主动卖",
    still_buy: "近5秒翻成主动买",
    mixed: "近5秒买卖打架",
    unknown: "近5秒主动流缺",
  }[rebound];
  let oiZh = "缺OI变化";
  if (oiBar === "delever") oiZh = `${oiWindow}仓位在减，过了现网OI计分线（去杠杆）`;
  else if (oiBar === "add_leverage") oiZh = `${oiWindow}仓位在加，过了现网OI计分线（加杠杆接刀）`;
  else if (oiDir === "down") oiZh = `${oiWindow}仓位略减，不到现网OI计分线，谈不上洗仓`;
  else if (oiDir === "up") oiZh = `${oiWindow}仓位略增，不到现网OI计分线，不像洗完`;
  else if (oiDir === "flat") oiZh = `${oiWindow || "OI"}几乎没动`;
  let reboundOi = "回升是新开多还是空头回补分不开";
  if (rebound === "still_buy" && oiDir === "down") reboundOi = "回升更像平仓回补（仓位在减），仍不是强平证据";
  else if (rebound === "still_buy" && oiDir === "up") reboundOi = "回升更像有人在加仓，不像空头已经平完";
  else if (rebound === "still_buy" && oiDir === "flat") reboundOi = "回升有主动买，但OI没动，开平分不开";
  return {
    summary: snap.flow_summary_zh
      ? String(snap.flow_summary_zh)
      : [dumpZh, reboundZh, oiZh, reboundOi].join("；"),
    limit: String(
      snap.flow_limit_zh
      || "无爆仓流，强平和止损分不开。主动买也分不开新开多和空头回补。只记账，不进开平仓门。",
    ),
    dump_1m: String(snap.dump_1m || dump),
    rebound_5s: String(snap.rebound_5s || rebound),
    oi_dir: String(snap.oi_dir || oiDir),
    oi_vs_score_bar: String(snap.oi_vs_score_bar || oiBar),
    liq_vs_stop: String(snap.liq_vs_stop || "unresolved"),
  };
}

function windowSide(buy: unknown, cvd: unknown): "still_sell" | "still_buy" | "mixed" | "unknown" {
  const b = buy == null || buy === "" ? null : Number(buy);
  const c = cvd == null || cvd === "" ? null : Number(cvd);
  const buyN = b != null && Number.isFinite(b) ? b : null;
  const cvdN = c != null && Number.isFinite(c) ? c : null;
  if (cvdN == null && buyN == null) return "unknown";
  const sellish = (cvdN != null && cvdN < 0) || (cvdN == null && buyN != null && buyN < 0.5);
  const buyish = (cvdN != null && cvdN > 0) || (cvdN == null && buyN != null && buyN >= 0.5);
  if (cvdN != null && buyN != null) {
    if ((cvdN < 0 && buyN >= 0.5) || (cvdN > 0 && buyN < 0.5)) return "mixed";
  }
  if (sellish && !buyish) return "still_sell";
  if (buyish && !sellish) return "still_buy";
  return "mixed";
}

function paperLevelsRead(snap: PaperMicroSnapshot | null | undefined): {
  summary: string;
  limit: string;
} | null {
  if (!snap) return null;
  if (snap.levels_summary_zh) {
    return {
      summary: String(snap.levels_summary_zh),
      limit: String(
        snap.levels_limit_zh
        || "本地高低点代理，不是盘口墙。只记账，不进开平仓门。",
      ),
    };
  }
  const bounce = snap.bounce_from_low_ratio;
  const px = Number(snap.mark_price ?? snap.entry_price);
  if (bounce == null || !Number.isFinite(Number(bounce))) return null;
  if (!Number.isFinite(px) || px <= 0) return null;
  const sup = px / (1 + Number(bounce));
  const dist = Number(bounce) * 100;
  const supTxt = sup >= 1 ? sup.toFixed(4) : String(Number(sup.toPrecision(6)));
  return {
    summary: `本波低点约 ${supTxt}（距低点 ${dist.toFixed(2)}%）。旧快照没有24h高/摆动，近处阻力缺。`,
    limit: "用距低点反推本波支撑。不是盘口墙。只记账，不进开平仓门。",
  };
}

function n(v: unknown): number | null {
  if (v == null || v === "") return null;
  const x = Number(v);
  return Number.isFinite(x) ? x : null;
}

function openEntryRead(snap: PaperMicroSnapshot, crowd: ExchangeCrowdRead): {
  summary: string;
  limit: string;
  tone: "ok" | "warn" | "bad" | "muted";
} {
  const bits: string[] = [];
  if (crowd.score != null) bits.push(crowd.summary_zh.split("；")[0] || crowd.badge_zh);
  else bits.push(crowd.summary_zh);
  const res = n(snap.resistance_dist_ratio);
  const tlow = n(snap.time_from_low_s);
  const age = n(snap.last_event_age_ms);
  const delta = n(snap.global_account_ls_delta_24h);
  const far = res != null && res >= 0.005;
  const tight = res != null && res < 0.002;
  const waited = tlow != null && tlow >= 30;
  const early = tlow != null && tlow < 15;
  const adding = delta != null && delta >= 0.05;
  const washing = delta != null && delta <= -0.05;
  if (tight && res != null) bits.push(`贴着阻力 ${(res * 100).toFixed(2)}%`);
  else if (far && res != null) bits.push(`离阻力 ${(res * 100).toFixed(2)}%`);
  if (early && tlow != null) bits.push(`刚创低 ${tlow.toFixed(0)}s`);
  else if (waited && tlow != null) bits.push(`低点后等了 ${tlow.toFixed(0)}s`);
  if (age != null && age < 60) bits.push(`成交很密 ${Math.round(age)}ms，更像还在砸`);
  let tone: "ok" | "warn" | "bad" | "muted" = crowd.tone;
  if (washing && far && waited) {
    bits.push("减多+离阻+等过低点，成交里硬止损少（口袋<20，不是门）");
    if (tone === "muted") tone = "ok";
  } else if (adding && tight) {
    bits.push("账户加多又贴阻力，成交里更像接飞刀（口袋<20，不是门）");
    tone = "bad";
  } else if (washing && early) {
    bits.push("账户在减多，但抄得太早，减多救不了");
    tone = "warn";
  }
  return {
    summary: bits.join("；"),
    limit: "只观察。不进开平仓门。贴阻/距低点口袋不足 20 笔，不能当门槛。",
    tone,
  };
}

function ExchangeCrowdCard({ crowd }: { crowd: ExchangeCrowdRead }) {
  return (
    <div className="mb-2 rounded border border-surface-border/80 bg-surface-2/40 px-2.5 py-2">
      <div className="flex flex-wrap items-center gap-2">
        <span className="text-[11px] font-medium text-slate-200">多空观察（账户24h）</span>
        <Badge tone={crowd.tone}>{crowd.badge_zh}</Badge>
      </div>
      <div className="mt-1 text-[12px] leading-5 text-slate-300">{crowd.summary_zh}</div>
      <div className="mt-1 text-[10px] leading-4 text-slate-500">{crowd.limit_zh}</div>
    </div>
  );
}

function LeverageStructureCard({ lev }: { lev: LeverageStructureRead }) {
  return (
    <div className="mb-2 rounded border border-surface-border/80 bg-surface-2/40 px-2.5 py-2">
      <div className="flex flex-wrap items-center gap-2">
        <span className="text-[11px] font-medium text-slate-200">杠杆观察（24h张数）</span>
        <Badge tone={lev.tone}>{lev.badge_zh}</Badge>
      </div>
      <div className="mt-1 text-[12px] leading-5 text-slate-300">{lev.summary_zh}</div>
      <div className="mt-1 text-[10px] leading-4 text-slate-500">{lev.limit_zh}</div>
    </div>
  );
}

function snapKindLine(snap: PaperMicroSnapshot): string {
  const kind = String(snap.snap_kind || "");
  if (kind.startsWith("followup")) {
    return `跟拍 T+${Math.round(Number(snap.offset_s || 0))}s · 只记账，不参与开平仓`;
  }
  if (kind === "exit") return "出场瞬间快照 · 只记账，不参与开平仓";
  if (kind === "reject") return "拒绝瞬间快照 · 对照组，只记账";
  if (kind === "reject_outcome") return "拒绝后60秒结果 · 对照组，只记账";
  if (kind === "legacy_bridge") return "切换桥接快照 · 旧口径不完整，不进分析样本";
  if (kind === "path_complete") return "价格路径完成 · 结果标签，只记账";
  return "开仓瞬间快照 · 只记账，不参与开平仓";
}

function fmt(v: unknown, format: FieldDef["format"], digits = 2): string {
  if (v == null || v === "") return "—";
  if (format === "bool") return Number(v) ? "是" : "否";
  if (format === "text") return flowLabel(v);
  const n = Number(v);
  if (!Number.isFinite(n)) return "—";
  if (format === "pct") return `${(n * 100).toFixed(digits)}%`;
  if (format === "sec") {
    if (n < 60) return `${n.toFixed(1)}s`;
    return `${Math.floor(n / 60)}m ${Math.round(n % 60)}s`;
  }
  if (format === "ms") {
    if (n < 1000) return `${Math.round(n)}ms`;
    return `${(n / 1000).toFixed(1)}s`;
  }
  if (format === "int") return String(Math.round(n));
  return n.toLocaleString(undefined, {
    maximumFractionDigits: digits,
    minimumFractionDigits: 0,
  });
}

function qualityTone(snap: PaperMicroSnapshot): "ok" | "warn" | "bad" | "muted" {
  const status = String(snap.quality?.status || "");
  if (status === "ok") return "ok";
  if (status === "legacy_partial" || status === "partial") return "warn";
  if (["missing", "stale", "source_error"].includes(status)) return "bad";
  if (Number(snap.input_valid) === 1) return "ok";
  if (String(snap.eligibility_tier || "") === "degraded") return "warn";
  if ((snap.missing ?? []).length >= 5) return "warn";
  return "muted";
}

function Cell({ label, value, hint }: { label: string; value: string; hint?: string }) {
  return (
    <div className="flex min-w-0 items-baseline justify-between gap-1 rounded border border-surface-border/70 bg-surface-2/40 px-2 py-1">
      <div className="truncate text-[10px] text-slate-500" title={hint || label}>
        {label}
      </div>
      <div className="shrink-0 font-mono text-xs tabular-nums text-slate-200">{value}</div>
    </div>
  );
}

export function PaperMicroSnapshotPanel({
  snap,
  dense,
}: {
  snap?: PaperMicroSnapshot | null;
  dense?: boolean;
}) {
  if (!snap || (!snap.schema && Object.keys(snap).length === 0)) {
    return (
      <div className="text-xs text-slate-500">
        开仓时未采到微观快照（旧仓或采集失败）。
      </div>
    );
  }

  const view = flattenPaperMicroSnapshot(snap);
  const missing = Array.isArray(view.missing) ? view.missing : [];
  const tone = qualityTone(view);
  const kind = String(view.snap_kind || "");
  const isOpen = kind === "open" || kind === "";
  const flow = isOpen ? null : paperFlowRead(view);
  const levels = paperLevelsRead(view);
  const crowd = exchangeCrowdRead(view);
  const lev = leverageStructureRead(view);
  const entry = isOpen ? openEntryRead(view, crowd) : null;
  const usefulMissing = missing.filter((m) => OPEN_KEEP_MISSING.has(m));
  const bookStatus = String(view.book_status || "");
  const bookOk = bookStatus === "ok" || bookStatus === "partial";
  const wallOk = Number(view.wall_summary_valid) === 1;

  return (
    <div className={dense ? "space-y-2" : "space-y-3"}>
      <div className="flex flex-wrap items-center gap-2 text-[11px] text-slate-400">
        <span>{snapKindLine(view)}</span>
        {view.code_version ? (
          <span className="font-mono text-[10px] text-slate-600">
            {String(view.code_version)}
            {view.config_hash ? ` · ${String(view.config_hash)}` : ""}
          </span>
        ) : null}
        <Badge tone={tone}>
          {view.quality?.status
            ? `质量 ${view.quality.status}`
            : Number(view.input_valid) === 1
              ? "数据有效"
              : view.eligibility_tier
                ? `质量 ${view.eligibility_tier}`
              : "质量未知"}
        </Badge>
        {view.quality?.analysis_eligible === 0 ? (
          <span className="text-status-warn">不进分析样本</span>
        ) : null}
        {view.quality?.execution?.status
          && view.quality.execution.status !== "not_applicable" ? (
          <Badge tone={view.quality.execution.status === "same_frame_depth" ? "ok" : "warn"}>
            成交证据 {view.quality.execution.status}
          </Badge>
        ) : null}
        {view.invalid_reason ? (
          <span className="text-status-warn">原因: {String(view.invalid_reason)}</span>
        ) : null}
      </div>

      {entry ? (
        <div className="rounded border border-accent/30 bg-accent/5 px-2.5 py-2">
          <div className="flex flex-wrap items-center gap-2">
            <span className="text-[11px] font-medium text-slate-200">开仓要点（只观察）</span>
            <Badge tone={entry.tone}>{crowd.badge_zh}</Badge>
          </div>
          <div className="mt-1 text-[12px] leading-5 text-slate-300">{entry.summary}</div>
          <div className="mt-1 text-[10px] leading-4 text-slate-500">{entry.limit}</div>
        </div>
      ) : null}

      {flow ? (
        <div className="rounded border border-accent/30 bg-accent/5 px-2.5 py-2">
          <div className="text-[11px] font-medium text-slate-200">这一帧能说到哪（只分析）</div>
          <div className="mt-1 text-[12px] leading-5 text-slate-300">{flow.summary}</div>
          <div className="mt-1 text-[10px] leading-4 text-slate-500">{flow.limit}</div>
        </div>
      ) : null}

      {levels ? (
        <div className="rounded border border-surface-border/80 bg-surface-2/40 px-2.5 py-2">
          <div className="text-[11px] font-medium text-slate-200">支撑 / 阻力（只分析）</div>
          <div className="mt-1 text-[12px] leading-5 text-slate-300">{levels.summary}</div>
          <div className="mt-1 text-[10px] leading-4 text-slate-500">{levels.limit}</div>
        </div>
      ) : null}

      {String(view.snap_kind || "") === "reject_outcome" ? (
        <div>
          <div className="mb-1 flex items-baseline gap-2">
            <span className="text-[11px] font-medium text-slate-300">拒点后视结果</span>
            <span className="text-[10px] text-slate-600">长方反事实；原始收益和 ATR 归一化分开</span>
          </div>
          <div className="grid grid-cols-2 gap-1.5 sm:grid-cols-3 xl:grid-cols-6">
            {OUTCOME_FIELDS.map((f) => {
              const raw = (view as Record<string, unknown>)[f.key as string];
              return (
                <Cell
                  key={String(f.key)}
                  label={f.label}
                  hint={f.hint}
                  value={raw == null || raw === "" ? "缺" : fmt(raw, f.format, f.digits)}
                />
              );
            })}
          </div>
        </div>
      ) : null}

      <Disclosure title="原始指标与数据缺项">
        <div className="space-y-3">
          {GROUPS.map((g) => {
            if (isOpen && g.hideOnOpen) return null;
            if (g.title === "挂单墙" && !wallOk) return null;
            if (g.title === "盘口" && !bookOk) return null;
            const cells = g.fields.map((f) => {
              const fromSnap = (view as Record<string, unknown>)[f.key as string];
              const fromFlow = flow
                ? (flow as Record<string, unknown>)[f.key as string]
                : undefined;
              const fromCrowd = (crowd as Record<string, unknown>)[f.key as string];
              const raw = fromSnap ?? fromFlow ?? fromCrowd;
              const empty = raw == null || raw === "";
              if (empty) return null;
              return (
                <Cell
                  key={String(f.key)}
                  label={f.label}
                  hint={f.hint}
                  value={fmt(raw, f.format, f.digits)}
                />
              );
            }).filter(Boolean);
            if (!cells.length) return null;
            return (
            <div key={g.title}>
              {g.title === "杠杆结构" && lev ? <LeverageStructureCard lev={lev} /> : null}
              {g.title === "多空情绪" && !isOpen ? <ExchangeCrowdCard crowd={crowd} /> : null}
              <div className="mb-1 flex flex-wrap items-baseline gap-2">
                <span className="text-[11px] font-medium text-slate-300">{g.title}</span>
                {g.title === "多空情绪" ? <Badge tone={crowd.tone}>{crowd.badge_zh}</Badge> : null}
                {g.title === "杠杆结构" && lev ? <Badge tone={lev.tone}>{lev.badge_zh}</Badge> : null}
                <span className="text-[10px] text-slate-600">{g.blurb}</span>
              </div>
              <div className="grid grid-cols-2 gap-1.5 sm:grid-cols-3 xl:grid-cols-6">
                {cells}
              </div>
            </div>
            );
          })}

          {usefulMissing.length > 0 ? (
            <div className="flex flex-wrap items-center gap-1 pt-0.5">
              <span className="text-[10px] text-slate-500">要点缺:</span>
              {usefulMissing.map((m) => (
                <Badge key={m} tone="muted">{m}</Badge>
              ))}
            </div>
          ) : null}
        </div>
      </Disclosure>
    </div>
  );
}

function PaperMicroDetail({
  symbol,
  snap,
  followEntries,
  hasExit,
  exitSnap,
}: {
  symbol: string;
  snap?: PaperMicroSnapshot | null;
  followEntries: [string, PaperMicroSnapshot][];
  hasExit: boolean;
  exitSnap?: PaperMicroSnapshot | null;
}) {
  const rootKind = String(snap?.snap_kind || "");
  const rootLabel = rootKind === "reject"
    ? "拒绝瞬间微观"
    : rootKind === "legacy_bridge"
      ? "切换桥接微观"
      : "开仓微观";
  return (
    <>
      <div className="mb-2 text-[11px] text-slate-500">
        {String(symbol || "").replace("/USDT:USDT", "")} · {rootLabel}
      </div>
      <PaperMicroSnapshotPanel snap={snap} dense />
      {followEntries.map(([off, frame]) => (
        <Disclosure key={off} title={frame.snap_kind === "reject_outcome" ? `拒绝后 ${off} 秒` : `开仓后 ${off} 秒`}>
          <PaperMicroSnapshotPanel snap={frame} dense />
        </Disclosure>
      ))}
      {hasExit ? (
        <Disclosure title="出场快照">
          <PaperMicroSnapshotPanel snap={exitSnap} dense />
        </Disclosure>
      ) : null}
    </>
  );
}

function paperFollowEntries(
  followups?: Record<string, PaperMicroSnapshot> | null,
): [string, PaperMicroSnapshot][] {
  return Object.entries(followups || {}).filter(
    (entry): entry is [string, PaperMicroSnapshot] => Boolean(entry[1] && typeof entry[1] === "object"),
  );
}

export function PaperMicroExpandable({
  symbol,
  header,
  snap,
  followups,
  exitSnap,
}: {
  symbol: string;
  header: ReactNode;
  snap?: PaperMicroSnapshot | null;
  followups?: Record<string, PaperMicroSnapshot> | null;
  exitSnap?: PaperMicroSnapshot | null;
}) {
  const [open, setOpen] = useState(false);
  const hasExit = Boolean(
    exitSnap && (exitSnap.schema || Object.keys(exitSnap).length > 2),
  );
  const followEntries = paperFollowEntries(followups);

  return (
    <div className="border-b border-surface-border/60">
      <button
        type="button"
        aria-expanded={open}
        className="flex w-full items-center gap-2 px-1 py-2.5 text-left hover:bg-surface-2/30 focus-visible:outline focus-visible:outline-accent"
        onClick={() => setOpen((value) => !value)}
      >
        <span aria-hidden="true" className="w-4 shrink-0 text-xs text-accent">{open ? "▾" : "▸"}</span>
        <span className="min-w-0 flex-1">{header}</span>
      </button>
      {open ? (
        <div className="border-t border-surface-border/40 bg-surface/40 px-3 py-3">
          <PaperMicroDetail
            symbol={symbol}
            snap={snap}
            followEntries={followEntries}
            hasExit={hasExit}
            exitSnap={exitSnap}
          />
        </div>
      ) : null}
    </div>
  );
}
