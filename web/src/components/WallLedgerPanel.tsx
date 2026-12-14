import { Component, useMemo, useState, type ReactNode } from "react";
import { useSearchParams } from "react-router-dom";
import { BinanceChartLink } from "./BinanceChartLink";
import { Card, ErrorBox, Loading, StatCell } from "./ui";
import { useResearchWallLedger, useResearchWallLedgerEvents } from "../hooks/queries";
import { api } from "../api";
import {
  px,
  symbolBase,
  wallDepthModeLabel,
  wallEventKindLabel,
  wallSubscriptionLooksWrong,
  wallTransportLabel,
} from "../lib/format";
import type { WallLedgerEvent, WallLedgerHealth, WallLedgerSymbolRow } from "../types";

const HOURS_CHOICES = [1, 6, 24] as const;
const KIND_ORDER = [
  "appeared", "pulled", "eaten", "flicker", "iceberg", "layering", "bait_confirmed", "bait_failed",
] as const;

function usdCompact(v: number | null | undefined): string {
  if (v == null || !Number.isFinite(v)) return "—";
  const abs = Math.abs(v);
  if (abs >= 10_000) return `${(v / 1000).toFixed(0)}k`;
  if (abs >= 1000) return `${(v / 1000).toFixed(1)}k`;
  if (abs >= 10) return v.toFixed(0);
  return v.toFixed(1);
}

function eventSize(event: WallLedgerEvent): number | null {
  const drop = Number(event.details?.dropped_notional);
  if (
    (event.event_kind === "pulled" || event.event_kind === "eaten") &&
    Number.isFinite(drop) &&
    drop > 0
  ) {
    return drop;
  }
  const peak = Number(event.peak_notional);
  return Number.isFinite(peak) && peak > 0 ? peak : null;
}

function clock(ts: number | null | undefined): string {
  if (!ts) return "—";
  return new Date(ts * 1000).toLocaleTimeString("zh-CN", { hour12: false });
}

class WallPanelErrorBoundary extends Component<{ children: ReactNode }, { message: string | null }> {
  state = { message: null as string | null };
  static getDerivedStateFromError(error: Error) {
    return { message: error.message || String(error) };
  }
  render() {
    if (this.state.message) {
      return <ErrorBox message={`挂单墙页出错：${this.state.message}`} />;
    }
    return this.props.children;
  }
}

export function WallLedgerPanel() {
  return (
    <WallPanelErrorBoundary>
      <WallLedgerBody />
    </WallPanelErrorBoundary>
  );
}

function WallLedgerBody() {
  const [searchParams, setSearchParams] = useSearchParams();
  const hoursRaw = Number(searchParams.get("hours") || searchParams.get("wall_hours") || 6);
  const hours = HOURS_CHOICES.includes(hoursRaw as 1 | 6 | 24) ? hoursRaw : 6;
  const urlSym = searchParams.get("sym") || searchParams.get("wall_sym") || "";

  const summary = useResearchWallLedger(hours);
  const symbols = Array.isArray(summary.data?.symbols) ? summary.data.symbols : [];
  const selected = useMemo(() => pickSymbol(symbols, urlSym), [symbols, urlSym]);
  const eventsQ = useResearchWallLedgerEvents(selected || undefined, hours);
  const [busy, setBusy] = useState(false);
  const [switchErr, setSwitchErr] = useState("");
  const [localSwitch, setLocalSwitch] = useState<boolean | null>(null);

  const setHours = (next: number) => {
    const params = new URLSearchParams(searchParams);
    if (next === 6) params.delete("hours");
    else params.set("hours", String(next));
    setSearchParams(params, { replace: true });
  };

  const setSymbol = (symbol: string) => {
    const params = new URLSearchParams(searchParams);
    params.set("sym", symbol);
    setSearchParams(params, { replace: true });
  };

  if (summary.isLoading && !summary.data) return <Card dense title="挂单墙"><Loading /></Card>;
  if (summary.error || summary.data?.ok === false) {
    return <ErrorBox message={String(summary.error || summary.data?.error || "墙账本接口不可用")} />;
  }

  const health = (summary.data?.health ?? {}) as WallLedgerHealth;
  const reportedOn = health.switch_on;
  const switchOn = localSwitch ?? (reportedOn !== false);
  const running = Boolean(health.running && health.enabled);
  const writeBad = Number(health.write_failures ?? 0) > 0 || Boolean(health.last_error);
  const subWarn = wallSubscriptionLooksWrong(health);
  const observedN = Number(health.observed_symbol_count ?? 0);
  const subscribedN = health.subscribed_symbol_count;
  const watchLabel = running
    ? (typeof subscribedN === "number"
      ? `盯${observedN}/订${subscribedN}`
      : `盯 ${observedN}`)
    : "未运行";
  const events = Array.isArray(eventsQ.data?.items) ? eventsQ.data.items : [];
  const row = symbols.find((item) => item.symbol === selected);

  const toggleCollect = async () => {
    if (busy) return;
    setBusy(true);
    setSwitchErr("");
    try {
      const res = await api.researchWallLedgerEnabled(!switchOn);
      if (!res.ok) {
        setSwitchErr(res.error || "开关写入失败");
        return;
      }
      setLocalSwitch(Boolean(res.enabled));
      await summary.refetch();
    } catch (err) {
      setSwitchErr(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="space-y-3 pt-1">
      <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-accent/25 bg-accent/[0.04] px-3 py-2 text-xs text-slate-300">
        <div>
          只研究、不进开单门。关采集会停订盘口、不再写新事件；库里旧记录还在。
          {health.telemetry_on === false ? (
            <span className="ml-1 text-status-warn">研究总开关也关着，墙开了也不会采。</span>
          ) : null}
        </div>
        <button
          type="button"
          onClick={toggleCollect}
          disabled={busy}
          className={`shrink-0 rounded-md px-2.5 py-1 text-[11px] ${
            switchOn
              ? "bg-status-ok/15 text-status-ok hover:bg-status-ok/25"
              : "bg-status-warn/15 text-status-warn hover:bg-status-warn/25"
          } disabled:opacity-50`}
        >
          {busy ? "写入中…" : switchOn ? "采集开着 · 点此停止" : "已停止 · 点此恢复"}
        </button>
      </div>
      {switchErr ? <div className="text-xs text-status-bad">{switchErr}</div> : null}

      <div className="grid grid-cols-2 gap-1.5 sm:grid-cols-5 xl:grid-cols-10">
        <StatCell
          label="旁路"
          value={watchLabel}
          tone={running && !subWarn ? "text-status-ok" : "text-status-warn"}
        />
        <StatCell
          label="订阅"
          value={wallDepthModeLabel(health.depth_subscription_mode)}
          tone={subWarn ? "text-status-warn" : running ? "text-status-ok" : undefined}
        />
        <StatCell label="急跌池" value={health.crash_symbol_count ?? 0} />
        <StatCell label={`近${hours}h事件`} value={summary.data?.event_count ?? 0} />
        <StatCell label="盘口更新" value={health.book_updates ?? 0} />
        <StatCell label="事件块" value={health.events_written ?? 0} />
        <StatCell label="1秒条" value={health.bars_written ?? 0} />
        <StatCell label="原始窗帧" value={health.raw_frames_written ?? 0} />
        <StatCell
          label="写失败"
          value={health.write_failures ?? 0}
          tone={writeBad ? "text-status-bad" : "text-status-ok"}
        />
        <StatCell
          label="前史不完整"
          value={health.history_incomplete_symbol_count ?? 0}
          tone={Number(health.history_incomplete_symbol_count ?? 0) > 0 ? "text-status-warn" : "text-status-ok"}
        />
        <StatCell
          label="退订成/待/败"
          value={`${health.unsubscribe_ok ?? "—"}/${health.unsubscribe_pending_count ?? 0}/${health.unsubscribe_failures ?? 0}`}
          tone={Number(health.unsubscribe_failures ?? 0) > 0 ? "text-status-warn" : undefined}
        />
      </div>
      <div className={`text-[10px] ${subWarn ? "text-status-warn" : "text-slate-600"}`}>
        {wallTransportLabel(health.transport_role)}
        {Number(health.priority_symbol_count ?? 0) > 0
          ? ` · 优先${health.priority_symbol_count}`
          : ""}
        {subWarn ? " · 订阅口径异常或现网未吃到增量代码" : ""}
      </div>
      {health.last_error ? (
        <div className="text-xs text-status-warn">最近错误：{health.last_error}</div>
      ) : null}

      <div className="flex flex-wrap items-center gap-1.5">
        {HOURS_CHOICES.map((h) => (
          <button
            key={h}
            type="button"
            onClick={() => setHours(h)}
            className={`rounded-md px-2 py-1 text-[11px] ${
              hours === h
                ? "bg-accent/15 text-accent"
                : "text-slate-500 hover:bg-surface-border/40 hover:text-slate-200"
            }`}
          >
            {h}小时
          </button>
        ))}
        <span className="text-[10px] text-slate-600">
          预热全量{health.warmup_top ? ` ${health.warmup_top}` : ""} ∪ 急跌全员 ∪ 真钱持仓
        </span>
      </div>

      <div className="grid gap-3 lg:grid-cols-[220px_minmax(0,1fr)]">
        <Card
          dense
          title="盯着的币"
          subtitle={running ? "点一只看事件" : switchOn ? "冷启动或池还空" : "采集已停，下面是库里旧记录"}
        >
          {symbols.length === 0 ? (
            <div className="py-6 text-center text-xs text-slate-500">还没有墙事件</div>
          ) : (
            <div className="max-h-[28rem] space-y-0.5 overflow-y-auto" role="listbox" aria-label="墙账本币列表">
              {symbols.map((item) => {
                const active = item.symbol === selected;
                return (
                  <button
                    key={item.symbol}
                    type="button"
                    role="option"
                    aria-selected={active}
                    onClick={() => setSymbol(item.symbol)}
                    className={`grid w-full grid-cols-[1fr_auto] gap-1 rounded-md px-2 py-1.5 text-left text-[11px] ${
                      active
                        ? "bg-accent/15 text-slate-100"
                        : "text-slate-400 hover:bg-surface-border/30 hover:text-slate-200"
                    }`}
                  >
                    <span className="min-w-0">
                      <span className="font-mono text-slate-200">{symbolBase(item.symbol)}</span>
                      {item.in_crash ? (
                        <span className="ml-1 text-[9px] text-status-warn">急跌</span>
                      ) : item.warmup_rank ? (
                        <span className="ml-1 text-[9px] text-slate-600">预热{item.warmup_rank}</span>
                      ) : null}
                    </span>
                    <span className="tabular-nums text-slate-500">{item.n}</span>
                    <span className="col-span-2 truncate text-[10px] text-slate-600">
                      撤{item.pulled} · 吃{item.eaten} · 闪{item.flicker} · 诱{item.bait_confirmed}
                    </span>
                  </button>
                );
              })}
            </div>
          )}
        </Card>

        <div className="space-y-3 min-w-0">
          <Card
            dense
            title={selected ? `${symbolBase(selected)} 事件` : "事件"}
            subtitle={
              selected ? (
                <span className="inline-flex flex-wrap items-center gap-x-2">
                  <BinanceChartLink symbol={selected} />
                  {row?.warmup_rank ? `预热第${row.warmup_rank}` : null}
                  {eventsQ.data?.truncated ? `最新 ${eventsQ.data.limit} 条，更早的被截掉` : null}
                  {eventsQ.data?.total != null ? `共 ${eventsQ.data.total} 条` : null}
                </span>
              ) : (
                "先选一只币"
              )
            }
          >
            {!selected ? (
              <div className="py-8 text-center text-xs text-slate-500">预热池起来后会自动盯前排</div>
            ) : eventsQ.isLoading && !eventsQ.data ? (
              <Loading />
            ) : eventsQ.error || eventsQ.data?.ok === false ? (
              <ErrorBox message={String(eventsQ.error || eventsQ.data?.error || "读事件失败")} />
            ) : events.length === 0 ? (
              <div className="py-8 text-center text-xs text-slate-500">
                这只币近{hours}小时还没记到厚墙事件
              </div>
            ) : (
              <>
                <KindCounts hours={hours} counts={row} />
                <div className="mt-2 max-h-[32rem] overflow-auto">
                  <table className="w-full text-left text-[11px]">
                    <thead className="sticky top-0 bg-surface-card text-[10px] text-slate-500">
                      <tr>
                        <th className="py-1 pr-2 font-normal">时间</th>
                        <th className="py-1 pr-2 font-normal">买卖</th>
                        <th className="py-1 pr-2 font-normal">类型</th>
                        <th className="py-1 pr-2 font-normal">价</th>
                        <th className="py-1 pr-2 font-normal">墙厚</th>
                        <th className="py-1 pr-2 font-normal">该价成交</th>
                        <th className="py-1 font-normal">备注</th>
                      </tr>
                    </thead>
                    <tbody>
                      {[...events].reverse().map((event, idx) => {
                        const tape = Number(event.details?.tape_notional ?? 0);
                        return (
                          <tr
                            key={`${event.ts_s}-${event.event_kind}-${event.price}-${idx}`}
                            className="border-t border-surface-border/50 hover:bg-surface-border/20"
                          >
                            <td className="py-1 pr-2 font-mono text-slate-400">{clock(event.ts_s)}</td>
                            <td className={`py-1 pr-2 ${event.side === "ask" ? "text-status-warn" : "text-sky-300"}`}>
                              {event.side === "ask" ? "卖压" : "买撑"}
                            </td>
                            <td className="py-1 pr-2 text-slate-200">{wallEventKindLabel(event.event_kind)}</td>
                            <td className="py-1 pr-2 font-mono">{px(event.price)}</td>
                            <td className="py-1 pr-2 font-mono">{usdCompact(eventSize(event))}</td>
                            <td className="py-1 pr-2 font-mono text-slate-400">
                              {tape > 0 ? usdCompact(tape) : "—"}
                            </td>
                            <td className="py-1 text-slate-500">
                              {eventNote(event)}
                            </td>
                          </tr>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              </>
            )}
          </Card>
        </div>
      </div>
    </div>
  );
}

function pickSymbol(symbols: WallLedgerSymbolRow[], urlSym: string): string {
  if (urlSym && symbols.some((item) => item.symbol === urlSym)) return urlSym;
  const beat = symbols.find((item) => item.symbol.startsWith("BEAT/"));
  if (beat) return beat.symbol;
  const hot = symbols.find((item) => item.n > 0);
  return (hot || symbols[0])?.symbol || "";
}

function oppositeNotional(event: WallLedgerEvent): number {
  const d = event.details || {};
  const explicit = Number(d.opposite_notional);
  if (Number.isFinite(explicit) && explicit > 0) return explicit;
  const buy = Number(d.buy_notional || 0);
  const sell = Number(d.sell_notional || 0);
  return event.side === "bid" ? sell : buy;
}

function eventNote(event: WallLedgerEvent): string {
  const d = event.details || {};
  const peak = Number(event.peak_notional || 0);
  const drop = Number(d.dropped_notional || 0);
  const peakNote = peak > 0 && drop > 0 && peak > drop * 1.5 ? `峰 ${usdCompact(peak)}` : "";
  if (event.event_kind === "bait_confirmed") {
    return `反向 ${usdCompact(oppositeNotional(event))}U / 墙 ${usdCompact(peak)}`;
  }
  if (event.event_kind === "bait_failed") {
    const reason = String(d.bait_reason || "");
    const opp = usdCompact(oppositeNotional(event));
    if (reason === "size") return `反向不足 ${opp}U`;
    if (reason === "ratio") return `同向为主 ${opp}U`;
    if (reason === "no_move") return `价没离开 ${opp}U`;
    return `未跟上 ${opp}U`;
  }
  if (event.event_kind === "pulled" && d.left_visible_book) {
    return ["掉出前20档", peakNote].filter(Boolean).join(" · ");
  }
  if (event.event_kind === "pulled" && d.pulled_on_approach) {
    return ["靠近就撤", peakNote].filter(Boolean).join(" · ");
  }
  if (event.event_kind === "pulled" && peakNote) return peakNote;
  if (event.event_kind === "eaten") {
    return ["对得上成交", peakNote].filter(Boolean).join(" · ");
  }
  if (event.event_kind === "flicker") return `闪${event.flicker_n ?? ""}次`;
  if (d.size_to_fill_unusable) return "磁带空，比例不可用";
  return peakNote;
}

function KindCounts({ hours, counts }: { hours: number; counts?: WallLedgerSymbolRow }) {
  return (
    <div className="flex flex-wrap gap-x-3 gap-y-1 text-[10px] text-slate-500">
      <span className="text-slate-600">近{hours}h全量</span>
      {KIND_ORDER.map((kind) => (
        <span key={kind}>
          {wallEventKindLabel(kind)} {counts ? Number(counts[kind] ?? 0) : 0}
        </span>
      ))}
    </div>
  );
}
