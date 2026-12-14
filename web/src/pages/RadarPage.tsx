import { TraderRadarChart } from "../components/TraderRadarChart";
import { useState, type ReactNode } from "react";
import { Badge, Card, Disclosure, ErrorBox, Loading, Metric, PageTabs } from "../components/ui";
import { DownCountCard, type BreadthView } from "../components/BreadthLadderCard";
import { BinanceChartLink } from "../components/BinanceChartLink";
import { SortTh } from "../components/SortTh";
import { useCockpit, useRadar, useResearchCrashCaptures, useResearchWarmupEpisodes } from "../hooks/queries";
import { useTableSort } from "../hooks/useTableSort";
import type { CrashCaptureItem } from "../types";
import { num, pct, px, time } from "../lib/format";

type PoolCol = {
  key: string;
  label: string;
  value: (r: Row) => number | string | null | undefined;
};

type Row = Record<string, unknown>;

function nameOf(r: Row): string {
  return String(r.name || String(r.symbol || "").replace("/USDT:USDT", "") || "—");
}

function shortSym(sym: string): string {
  return sym.replace("/USDT:USDT", "");
}

function rowPrice(r: Row): number | null {
  const top = Number(r.price);
  if (Number.isFinite(top) && top > 0) return top;
  const eng = r.engine as Record<string, unknown> | undefined;
  const ep = Number(eng?.price);
  if (Number.isFinite(ep) && ep > 0) return ep;
  return null;
}

/** 急跌进池触发价：首捕优先，没有则用最新命中价。 */
function crashTriggerPx(r: Row): number | null {
  const first = Number(r.first_signal_px ?? r.trigger_px);
  if (Number.isFinite(first) && first > 0) return first;
  const latest = Number(r.signal_px);
  if (Number.isFinite(latest) && latest > 0) return latest;
  return null;
}

function withPositionFlag(rows: Row[], openSymbols: Set<string>): Row[] {
  return rows.map((r) => {
    const sym = String(r.symbol || "");
    const flagged = Boolean(r.in_position) || (sym ? openSymbols.has(sym) : false);
    return flagged === Boolean(r.in_position) ? r : { ...r, in_position: flagged };
  });
}

function engStatus(r: Row): string {
  const eng = r.engine as Record<string, unknown> | undefined;
  const status = String(eng?.status ?? "—");
  if (r.in_position && (status === "空闲等待" || status === "IDLE" || status === "—")) {
    return "在仓守护";
  }
  return status;
}

function SymbolCell({ r }: { r: Row }) {
  return (
    <td className="py-2 pr-3 font-medium text-slate-200">
      <BinanceChartLink symbol={String(r.symbol || "")} label={nameOf(r)} />
      {r.in_position ? (
        <span className="ml-1">
          <Badge tone="ok">在仓</Badge>
        </span>
      ) : null}
    </td>
  );
}

type RadarView = "pools" | "research";

export function RadarPage() {
  const [view, setView] = useState<RadarView>("pools");
  const q = useRadar();
  const cockpit = useCockpit();
  const episodes = useResearchWarmupEpisodes({}, 120, view === "research");
  const captures = useResearchCrashCaptures(24, view === "pools");
  if (q.isLoading) return <Loading />;
  if (q.error) return <ErrorBox message={String(q.error)} />;
  const d = q.data!;
  if (!d.ok) return <ErrorBox message={d.error || "雷达快照不可用"} />;

  const snap = cockpit.data?.snapshot;
  const breadth = (snap?.breadth ?? null) as BreadthView | null;
  const openSymbols = new Set(
    ((snap?.positions as Row[] | undefined) ?? [])
      .map((p) => String(p.symbol || ""))
      .filter(Boolean),
  );
  const warmup = withPositionFlag((d.warmup ?? []) as Row[], openSymbols);
  const crash = withPositionFlag((d.crash ?? []) as Row[], openSymbols);
  const shadowElastic = (d.shadow_elastic ?? []) as Row[];
  const poolShadow = (d.pool_shadow ?? {}) as Row;
  const borrowed = Number(poolShadow.borrowed_slot_count ?? 0);
  const shadowOnly = shadowElastic.filter((row) => Boolean(row.shadow_only));
  const poolSymbols = new Set([...crash, ...warmup].map((row) => String(row.symbol || "")));
  const extraWatchlist = (d.watchlist ?? []).filter((symbol) => !poolSymbols.has(symbol));
  const compare = episodes.data?.compare;
  const activeEps = episodes.data?.active_episodes ?? [];
  const recentEvents = (episodes.data?.events ?? []).slice(0, 24);

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1">
        <h1 className="text-lg font-semibold text-slate-100">市场雷达</h1>
        <Badge tone={d.radar_active ? "ok" : "warn"}>{d.radar_active ? "扫描中" : "扫描未就绪"}</Badge>
        <span className="text-xs text-slate-400">覆盖 {d.radar_coin_count ?? "—"} 个标的 · 快照 {time(d.ts as number)}</span>
        {d.radar_last_alert ? <span className="text-xs text-status-warn">{d.radar_last_alert}</span> : null}
      </div>
      <RadarConfigLine config={d.pool_effective_config ?? {}} />
      {cockpit.data?.stale ? <ErrorBox message="主进程快照已过期，当前行情和池内名单可能有变化。" /> : null}
      <TraderRadarChart fallback={<DownCountCard view={breadth} />} />

      <PageTabs<RadarView>
        dense active={view} onChange={setView}
        tabs={[
          { id: "pools", label: "预热与急跌" },
          { id: "research", label: "影子对照" },
        ]}
      />

      {view === "pools" ? (
        <div className="grid items-start gap-3 min-[900px]:grid-cols-[minmax(0,2fr)_minmax(0,3fr)]">
          <Card dense className="min-w-0" title="预热池" subtitle={`${warmup.length}/${d.warmup_size ?? "—"}`}>
            <PoolTable
              rows={warmup}
              empty="预热池为空"
              className="max-h-[34rem]"
              cols={[
                { key: "price", label: "价格", value: (r) => rowPrice(r) },
                { key: "score", label: "评分", value: (r) => Number(r.score) },
                { key: "drop24h", label: "24h", value: (r) => Number(r.drop_24h) },
                { key: "vol", label: "量能", value: (r) => Number(r.vol) || 0 },
                { key: "engine", label: "引擎", value: (r) => engStatus(r) },
              ]}
              render={(r) => (
                <>
                  <td className="py-2 pr-3 font-mono tabular-nums text-slate-200">{px(rowPrice(r))}</td>
                  <td className="py-2 pr-3 font-mono text-slate-300">{num(r.score as number)}</td>
                  <td className="py-2 pr-3 font-mono text-slate-400">{pct(r.drop_24h as number, 1)}</td>
                  <td className="py-2 pr-3 font-mono text-xs text-slate-500">
                    {num(((r.vol as number) || 0) / 1e6, 1)}M
                  </td>
                  <td className="py-2 text-xs text-slate-400">{engStatus(r)}</td>
                </>
              )}
            />
          </Card>
          <div className="min-w-0 space-y-3">
            <Card dense title="急跌观察" subtitle="含已离开急跌池的记录">
              <CrashCaptureFeed
                items={captures.data?.items ?? []}
                loading={captures.isLoading}
                error={captures.error ? String(captures.error) : captures.data?.error}
              />
            </Card>
            <Card
              dense
              title="急跌池"
              subtitle={`${crash.length}/${d.crash_size ?? "—"} · 已开仓受保护`}
            >
              <PoolTable
                rows={crash}
                empty="当前没有标的在急跌池"
                className="max-h-[22rem]"
                cols={[
                  { key: "price", label: "价格", value: (r) => rowPrice(r) },
                  { key: "trigger", label: "触发", value: (r) => crashTriggerPx(r) },
                  { key: "score", label: "评分", value: (r) => Number(r.score) },
                  { key: "drop1m", label: "1m", value: (r) => Number(r.drop_1m) },
                  { key: "drop3m", label: "3m", value: (r) => Number(r.drop_3m) },
                  { key: "drop24h", label: "24h", value: (r) => Number(r.drop_24h) },
                  { key: "until", label: "剩时", value: (r) => Number(r.until) || 0 },
                  { key: "engine", label: "引擎", value: (r) => engStatus(r) },
                ]}
                render={(r) => {
                  const until = Number(r.until || 0);
                  const left = until > 0 ? Math.max(0, until - Date.now() / 1000) : 0;
                  return (
                    <>
                      <td className="py-2 pr-2 font-mono tabular-nums text-slate-200">{px(rowPrice(r))}</td>
                      <td className="py-2 pr-2 font-mono tabular-nums text-slate-400">{px(crashTriggerPx(r))}</td>
                      <td className="py-2 pr-2 font-mono text-slate-300">{num(r.score as number)}</td>
                      <td className="py-2 pr-2 font-mono text-status-warn">{pct(r.drop_1m as number, 1)}</td>
                      <td className="py-2 pr-2 font-mono text-status-warn">{pct(r.drop_3m as number, 1)}</td>
                      <td className="py-2 pr-2 font-mono text-slate-500">{pct(r.drop_24h as number, 1)}</td>
                      <td className="py-2 pr-2 font-mono text-xs text-slate-400">
                        {r.in_position ? "保护" : left > 0 ? `${Math.round(left)}s` : "—"}
                      </td>
                      <td className="py-2 text-xs text-slate-400">{engStatus(r)}</td>
                    </>
                  );
                }}
              />
            </Card>
          </div>
        </div>
      ) : null}

      {view === "pools" && extraWatchlist.length > 0 ? (
        <Disclosure title={d.dual_pool ? `其余监控标的 · ${extraWatchlist.length}` : `当前监控标的 · ${extraWatchlist.length}`}>
          <div className="flex flex-wrap gap-1.5">
            {extraWatchlist.map((symbol) => <Badge key={symbol}>{shortSym(symbol)}</Badge>)}
          </div>
        </Disclosure>
      ) : null}

      {view === "research" ? (
        <div className="space-y-3">
          <Card
            dense
            title="弹性影子"
            subtitle={`影子独有 ${shadowOnly.length} · 借位 ${borrowed}`}
          >
            <div className="flex flex-wrap gap-1.5">
              {shadowOnly.map((row) => {
                const label = nameOf(row);
                const discoveryId = String(row.discovery_id || "");
                return (
                  <span key={`${label}-${discoveryId}`} title={discoveryId || "尚无 discovery_id"}>
                    <Badge tone="accent">
                      {label}
                    </Badge>
                  </span>
                );
              })}
              {shadowOnly.length === 0 ? (
                <span className="text-xs text-slate-500">暂无影子独有标的</span>
              ) : null}
            </div>
          </Card>

          <Card
            dense
            title="预热事件对照"
            subtitle="旁路账本，不改实盘排序"
          >
            {episodes.isLoading ? (
              <div className="text-xs text-slate-500">加载中…</div>
            ) : episodes.error ? (
              <div className="text-xs text-status-warn">对照接口暂不可用</div>
            ) : (
              <div className="space-y-3">
                <div className="grid grid-cols-2 gap-2 sm:grid-cols-5">
                  <Metric dense label="重叠" value={compare?.overlap_count ?? 0} />
                  <Metric
                    dense
                    label="影子独有"
                    value={compare?.shadow_only_count ?? 0}
                    tone={(compare?.shadow_only_count ?? 0) > 0 ? "text-accent" : undefined}
                  />
                  <Metric dense label="实盘独有" value={compare?.actual_only_count ?? 0} />
                  <Metric dense label="已升级盯" value={compare?.escalated_count ?? 0} />
                  <Metric dense label="活跃 episode" value={activeEps.length} />
                </div>
                {compare?.note ? (
                  <div className="text-xs text-slate-500">{compare.note}</div>
                ) : null}
                <div className="space-y-3">
                  <div>
                    <div className="mb-2 text-xs text-slate-500">预热研究独有标的</div>
                    <div className="flex flex-wrap gap-1.5">
                      {(compare?.shadow_only ?? []).slice(0, 24).map((sym) => (
                        <Badge key={sym} tone="accent">{shortSym(sym)}</Badge>
                      ))}
                      {(compare?.shadow_only ?? []).length === 0 ? (
                        <span className="text-xs text-slate-500">无</span>
                      ) : null}
                    </div>
                  </div>
                  <div>
                    <div className="mb-2 text-xs text-slate-500">近期预热事件</div>
                    <div className="max-h-48 space-y-1 overflow-auto text-xs font-mono text-slate-400">
                      {recentEvents.length === 0 ? (
                        <div className="text-slate-500">尚无事件；旁路约 2 分钟刷新一轮 1m</div>
                      ) : (
                        recentEvents.map((ev) => (
                          <div key={`${ev.id}-${ev.event_ts_s}-${ev.kind}`}>
                            {time(Number(ev.event_ts_s || 0))} · {shortSym(String(ev.symbol || ""))} ·{" "}
                            {ev.kind}
                            {ev.warmup_escalated ? " ·↑" : ""}
                            {ev.validation_mode ? ` · ${ev.validation_mode}` : ""}
                            {ev.in_actual_watchlist ? " · 池内" : " · 池外"}
                          </div>
                        ))
                      )}
                    </div>
                  </div>
                </div>
              </div>
            )}
          </Card>
        </div>
      ) : null}

    </div>
  );
}

function timeHms(ts: number | null | undefined): string {
  if (!ts) return "—";
  return new Date(ts * 1000).toLocaleTimeString("zh-CN", { hour12: false });
}

function CrashCaptureFeed({
  items,
  loading,
  error,
}: {
  items: CrashCaptureItem[];
  loading: boolean;
  error?: string | null;
}) {
  return (
    <div className="max-h-[26rem] overflow-auto">
      {loading ? (
        <div className="text-xs text-slate-500">加载中…</div>
      ) : error ? (
        <div className="text-xs text-status-warn">{error}</div>
      ) : items.length === 0 ? (
        <div className="text-xs text-slate-500">暂无急跌捕获</div>
      ) : (
        <table className="w-full min-w-[360px] text-left text-sm">
          <thead className="sticky top-0 bg-[#0c121c] text-xs text-slate-500">
            <tr className="border-b border-surface-border">
              <th className="pb-2 pr-2">时间</th>
              <th className="pb-2 pr-2">标的</th>
              <th className="pb-2 pr-2">触发</th>
              <th className="pb-2 pr-2">评分</th>
              <th className="pb-2 pr-2">1m</th>
              <th className="pb-2 pr-2">3m</th>
              <th className="pb-2">来源</th>
            </tr>
          </thead>
          <tbody>
            {items.map((ev) => (
              <tr
                key={`${ev.candidate_id || ev.symbol}-${ev.event_ts_s}`}
                className="border-b border-surface-border/50"
              >
                <td className="py-2 pr-2 font-mono text-xs text-slate-500">
                  {timeHms(Number(ev.event_ts_s || 0))}
                </td>
                <td className="py-2 pr-2 font-medium text-slate-200">
                  <BinanceChartLink symbol={ev.symbol} label={shortSym(ev.symbol)} />
                  {ev.in_crash_now ? (
                    <span className="ml-1">
                      <Badge tone="warn">在池</Badge>
                    </span>
                  ) : null}
                </td>
                <td className="py-2 pr-2 font-mono tabular-nums text-slate-400">
                  {px(ev.trigger_px)}
                </td>
                <td className="py-2 pr-2 font-mono text-slate-300">{num(ev.score)}</td>
                <td className="py-2 pr-2 font-mono text-status-warn">{pct(ev.drop_1m, 1)}</td>
                <td className="py-2 pr-2 font-mono text-status-warn">{pct(ev.drop_3m, 1)}</td>
                <td className="py-2 text-xs text-slate-400">{ev.source_label || "—"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

function RadarConfigLine({ config }: { config: Row }) {
  const minVolume = config.min_volume_24h_usdt as number | undefined;
  const holdSeconds = config.crash_hold_s as number | undefined;
  const settings = [
    { label: "容量", value: `${config.warmup_size ?? "—"}+${config.crash_size ?? "—"} / ${config.watchlist_size ?? "—"}` },
    {
      label: "急跌 1m / 3m",
      value: `${pct(config.crash_drop_1m_ratio as number, 1)} / ${pct(config.crash_drop_3m_ratio as number, 1)}`,
    },
    {
      label: "24h 参考 / 封顶",
      value: `${pct(config.drop24h_entry_min_ratio as number, 1)} / ${pct(config.drop_cap_ratio as number, 1)}`,
    },
    { label: "急跌保留", value: holdSeconds == null ? "—" : `${Math.round(holdSeconds)}s` },
    { label: "最低成交额", value: minVolume == null ? "—" : `${num(minVolume / 1e6, 1)}M` },
  ];
  return (
    <div className="flex items-baseline gap-3 overflow-x-auto whitespace-nowrap rounded-lg border border-surface-border bg-surface-card/70 px-3 py-2 text-xs">
      <h2 className="shrink-0 font-semibold text-slate-200">现网配置</h2>
      <dl className="flex shrink-0 divide-x divide-surface-border">
        {settings.map(({ label, value }) => (
          <div key={label} className="flex gap-1.5 px-3 first:pl-0 last:pr-0">
            <dt className="text-slate-400">{label}</dt>
            <dd className="tabular-nums text-slate-200">{value}</dd>
          </div>
        ))}
      </dl>
    </div>
  );
}

function PoolTable({
  rows,
  empty,
  cols,
  render,
  className,
}: {
  rows: Row[];
  empty: string;
  cols: PoolCol[];
  render: (r: Row) => ReactNode;
  className?: string;
}) {
  const { sorted, sort, toggle } = useTableSort(rows, (r, key) => {
    if (key === "symbol") return nameOf(r);
    const col = cols.find((c) => c.key === key);
    return col ? col.value(r) : null;
  });
  if (rows.length === 0) {
    return <div className="py-1.5 text-xs text-slate-500">{empty}</div>;
  }
  return (
    <div className={["overflow-x-auto overflow-y-auto", className || "max-h-[480px]"].filter(Boolean).join(" ")}>
      <table className="w-full whitespace-nowrap text-left text-xs">
        <thead className="sticky top-0 bg-[#0c121c] text-xs text-slate-500">
          <tr className="border-b border-surface-border">
            <SortTh label="标的" sortKey="symbol" sort={sort} onToggle={toggle} className="pb-2 pr-3" />
            {cols.map((c) => (
              <SortTh
                key={c.key}
                label={c.label}
                sortKey={c.key}
                sort={sort}
                onToggle={toggle}
                className="pb-2 pr-2"
              />
            ))}
          </tr>
        </thead>
        <tbody>
          {sorted.map((r, i) => (
            <tr key={`${nameOf(r)}-${i}`} className="border-b border-surface-border/50">
              <SymbolCell r={r} />
              {render(r)}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
