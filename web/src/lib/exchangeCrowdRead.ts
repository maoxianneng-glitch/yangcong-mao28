/** 与 core/exchange_crowd_score.read_exchange_crowd 对齐。观察分 v2：只看账户多空 24h 变。 */

export const EXCHANGE_CROWD_SCHEMA = "exchange_crowd_read_v2";

const ACC_DELTA_BAR = 0.20;
const OI_NOISE_ABS = 0.001;
const OI_NOTE_DROP = 0.002;

export type ExchangeCrowdTone = "ok" | "warn" | "bad" | "muted";

export type ExchangeCrowdPart = {
  key: string;
  score?: number;
  note: string;
};

export type ExchangeCrowdRead = {
  schema: string;
  score: number | null;
  label: "friendly" | "mixed" | "hostile" | "missing";
  label_zh: string;
  badge_zh: string;
  tone: ExchangeCrowdTone;
  coverage: "complete_24h" | "endpoints_only" | "unverified" | "missing";
  summary_zh: string;
  limit_zh: string;
  parts: ExchangeCrowdPart[];
  used: string[];
  global_long_share?: number | null;
  top_acc_long_share?: number | null;
  top_pos_long_share?: number | null;
};

export type LeverageStructureRead = {
  badge_zh: string;
  tone: ExchangeCrowdTone;
  summary_zh: string;
  limit_zh: string;
};

/** 多空比 → 多仓占比。68.4%/31.6% 就是比值 2.16，不是新数据。 */
export function lsLongShare(ratio: unknown): number | null {
  const r = num(ratio);
  if (r == null || r < 0) return null;
  return r / (1 + r);
}

type SnapLike = Record<string, unknown> | null | undefined;

function num(v: unknown): number | null {
  if (v == null || v === "") return null;
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

function truthy(v: unknown): boolean {
  return v === 1 || v === true || v === "1";
}

function clamp(n: number, lo = 0, hi = 100): number {
  return Math.max(lo, Math.min(hi, n));
}

function part(key: string, score: number | null, note: string): ExchangeCrowdPart {
  return score == null ? { key, note } : { key, score: Math.round(score * 10) / 10, note };
}

const LIMIT =
  "观察分 v2 只看币安账户多空 24h 变（优先全局）。短窗 OI、大户持仓比不进分。只记账，不进开平仓门，也不接未接线的 oi_score。";

function missing(): ExchangeCrowdRead {
  return {
    schema: EXCHANGE_CROWD_SCHEMA,
    score: null,
    label: "missing",
    label_zh: "缺",
    badge_zh: "观察分 缺",
    tone: "muted",
    coverage: "missing",
    summary_zh: "这一帧没有全局/大户账户多空 24h 变，评不了。",
    limit_zh: LIMIT,
    parts: [],
    used: [],
  };
}

function accountDelta(snap: Record<string, unknown>): ExchangeCrowdPart | null {
  const glob = num(snap.global_account_ls_delta_24h);
  const topAcc = num(snap.top_trader_account_ls_delta_24h);
  let key = "";
  let delta = 0;
  let name = "";
  if (glob != null) {
    key = "global_acc_delta";
    delta = glob;
    name = "全局账户24h";
  } else if (topAcc != null) {
    key = "top_acc_delta";
    delta = topAcc;
    name = "大户账户24h";
  } else {
    return null;
  }
  const score = clamp(50 - (delta / ACC_DELTA_BAR) * 50);
  let note = `${name}没动`;
  if (delta <= -0.15) note = `${name}在减多 ${delta.toFixed(3)}`;
  else if (delta >= 0.15) note = `${name}在加多 ${delta.toFixed(3)}`;
  else if (delta < 0) note = `${name}略减 ${delta.toFixed(3)}`;
  else if (delta > 0) note = `${name}略增 ${delta.toFixed(3)}`;
  return part(key, score, note);
}

function sideNotes(snap: Record<string, unknown>): ExchangeCrowdPart[] {
  const notes: ExchangeCrowdPart[] = [];
  const pos = num(snap.top_trader_position_ls_ratio);
  if (pos != null) {
    if (pos >= 1.5) notes.push(part("whale_pos_note", null, `大户持仓仍偏多 ${pos.toFixed(2)}（水平弱相关，不进分）`));
    else if (pos <= 0.8) notes.push(part("whale_pos_note", null, `大户持仓偏空 ${pos.toFixed(2)}（水平弱相关，不进分）`));
  }
  const d5 = num(snap.oi_d5m);
  const d15 = num(snap.oi_d15m);
  const oi = d5 != null ? d5 : d15;
  const window = d5 != null ? "5m" : d15 != null ? "15m" : "";
  if (oi != null && oi <= -OI_NOTE_DROP) {
    notes.push(part("oi_short_note", null, `${window} OI 还在掉 ${(oi * 100).toFixed(2)}%（成交里左尾更差，不进分）`));
  } else if (oi != null && Math.abs(oi) < OI_NOISE_ABS) {
    notes.push(part("oi_short_note", null, `${window} OI 几乎没动（不进分）`));
  }
  const posD = num(snap.top_trader_position_ls_delta_24h);
  if (posD != null && Math.abs(posD) >= 0.2) {
    const direction = posD < 0 ? "减" : "加";
    notes.push(part("whale_pos_delta_note", null, `大户持仓24h在${direction}多 ${posD.toFixed(3)}（成交里方向不稳，不进分）`));
  }
  return notes;
}

function labelOf(score: number): { label: "friendly" | "mixed" | "hostile"; label_zh: string } {
  if (score >= 65) return { label: "friendly", label_zh: "偏减多" };
  if (score >= 45) return { label: "mixed", label_zh: "中性" };
  return { label: "hostile", label_zh: "偏加多" };
}

export function exchangeCrowdRead(snap: SnapLike): ExchangeCrowdRead {
  if (!snap || typeof snap !== "object") return missing();
  const shares = {
    global_long_share: lsLongShare(snap.global_account_ls_ratio),
    top_acc_long_share: lsLongShare(snap.top_trader_account_ls_ratio),
    top_pos_long_share: lsLongShare(snap.top_trader_position_ls_ratio),
  };
  const scored = accountDelta(snap);
  if (!scored || scored.score == null) return { ...missing(), ...shares };
  const notes = sideNotes(snap);
  const complete = truthy(snap.crowd_all_required_complete_24h);
  const endpoints = truthy(snap.crowd_endpoints_complete);
  let coverage: ExchangeCrowdRead["coverage"] = "unverified";
  let coverageZh = "24h未核覆盖";
  if (complete) {
    coverage = "complete_24h";
    coverageZh = "";
  } else if (endpoints) {
    coverage = "endpoints_only";
    coverageZh = "24h覆盖不完整";
    notes.unshift(part("coverage_note", null, "24h覆盖不完整，账户变分仅供参考"));
  } else {
    notes.unshift(part("coverage_note", null, "24h覆盖未核，账户变分仅供参考"));
  }
  const score = scored.score;
  const { label, label_zh } = labelOf(score);
  let tone: ExchangeCrowdTone = label === "friendly" ? "ok" : label === "mixed" ? "warn" : "bad";
  if (coverage !== "complete_24h" && tone === "ok") tone = "warn";
  let badge = `观察分 ${Math.round(score)} · ${label_zh}`;
  if (coverageZh) badge = `${badge} · ${coverageZh}`;
  return {
    schema: EXCHANGE_CROWD_SCHEMA,
    score: Math.round(score * 10) / 10,
    label,
    label_zh,
    badge_zh: badge,
    tone,
    coverage,
    summary_zh: [scored.note, ...notes.map((n) => n.note)].join("；"),
    limit_zh: LIMIT,
    parts: [scored, ...notes],
    used: [scored.key],
    ...shares,
  };
}

const LEV_LIMIT =
  "杠杆看 24h 张数 OI。短窗 5/15 分和未接线的 oi_score 只旁注。主动流在买盘组。只记账，不进开平仓门。";

export function leverageStructureRead(snap: SnapLike): LeverageStructureRead | null {
  if (!snap || typeof snap !== "object") return null;
  const oi24 = num(snap.oi_change_24h_ratio);
  const d5 = num(snap.oi_d5m);
  const d15 = num(snap.oi_d15m);
  const short = d5 ?? d15;
  const window = d5 != null ? "5m" : d15 != null ? "15m" : "";
  if (oi24 == null && short == null) return null;

  const bits: string[] = [];
  let tone: ExchangeCrowdTone = "muted";
  let badge = "杠杆 缺24h";
  if (oi24 != null) {
    const pct = (oi24 * 100).toFixed(1);
    if (oi24 >= 0.05) {
      badge = `24h张数 +${pct}%`;
      tone = "warn";
      bits.push(`24h 张数加了 ${pct}%（成交里左尾更差，胜率仍过半，不进分）`);
    } else if (oi24 <= -0.05) {
      badge = `24h张数 ${pct}%`;
      tone = "ok";
      bits.push(`24h 张数减了 ${pct}%`);
    } else {
      badge = `24h张数 ${pct}%`;
      bits.push(`24h 张数变化 ${pct}%，幅度不大`);
    }
  }
  if (short != null && short <= -0.002) {
    bits.push(`${window} 还在掉 ${(short * 100).toFixed(2)}%（短窗，不成交主线索）`);
  } else if (short != null && short >= 0.02) {
    bits.push(`${window} 在加 ${(short * 100).toFixed(2)}%（短窗计分线未接线）`);
  }
  if (!bits.length) bits.push("杠杆字段在，但说不出 24h 张数方向。");
  return {
    badge_zh: badge,
    tone,
    summary_zh: bits.join("；"),
    limit_zh: LEV_LIMIT,
  };
}
