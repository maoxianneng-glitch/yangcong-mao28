import { Link, Navigate, useSearchParams } from "react-router-dom";
import { BreadthLadderCard, type BreadthView } from "../components/BreadthLadderCard";
import { Badge, Card, ErrorBox, Loading } from "../components/ui";
import { BinanceChartLink } from "../components/BinanceChartLink";
import { ClosedBooksCard } from "../components/ClosedBooksCard";
import { useCockpit, usePositions } from "../hooks/queries";
import { dur, num, pct, retTone, time, usd } from "../lib/format";
import type { CloseBookRow, LivePosition } from "../types";

export function OverviewPage() {
  const [searchParams] = useSearchParams();
  return searchParams.get("panel") === "live-micro" ? <Navigate to="/micro" replace /> : <OverviewContent />;
}

function OverviewContent() {
  const cockpit = useCockpit();
  const pos = usePositions();

  if (cockpit.isLoading && pos.isLoading) return <Loading />;
  if (cockpit.error && pos.error) {
    return <ErrorBox message={String(cockpit.error || pos.error)} />;
  }

  const snap = (cockpit.data?.snapshot ?? {}) as Record<string, unknown>;
  const positions = (pos.data?.positions ?? snap.positions ?? []) as LivePosition[];
  const risk = (pos.data?.risk ?? snap.risk ?? {}) as Record<string, unknown>;
  const sl = (pos.data?.sl_coverage ?? snap.sl_coverage ?? {}) as { ok?: number; total?: number };
  const regime = (snap.regime ?? {}) as { label?: string };
  const breadth = (snap.breadth ?? null) as BreadthView | null;
  const closeBooks = (Array.isArray(snap.close_books) ? snap.close_books : []) as CloseBookRow[];
  const source = pos.data?.source ?? "—";
  const stale = pos.data?.stale ?? cockpit.data?.stale ?? true;

  const totalNotional = Number(risk.total_notional ?? positions.reduce((a, p) => a + (p.notional ?? 0), 0));
  const dailyRealized = Number(risk.daily_realized ?? 0);
  const dailyUnreal = Number(risk.daily_unrealized ?? 0);
  const stopLossOk = sl.ok ?? 0;
  const stopLossTotal = sl.total ?? 0;
  const metrics = [
    { label: "持仓数", value: `${positions.length}/${risk.max_positions ?? "—"}` },
    { label: "名义敞口", value: num(totalNotional, 0) },
    { label: "当日已实现", value: usd(dailyRealized), tone: retTone(dailyRealized) },
    {
      label: "未实现 · 止损",
      value: `${usd(dailyUnreal)} · ${stopLossOk}/${stopLossTotal}`,
      tone: stopLossTotal > 0 && stopLossOk < stopLossTotal ? "text-status-bad" : retTone(dailyUnreal),
    },
    { label: "大盘", value: regime.label ?? "—" },
    { label: "雷达币", value: Number(snap.radar_coin_count ?? 0) },
    {
      label: "双池",
      value: snap.dual_pool ? `预热${snap.warmup_size ?? "?"} / 急跌${snap.crash_size ?? "?"}` : "关闭",
    },
  ];

  return (
    <div className="space-y-3">
      {(pos.data?.error || cockpit.data?.error || stale) && (
        <ErrorBox
          message={
            pos.data?.error ||
            cockpit.data?.error ||
            cockpit.data?.hint ||
            `快照可能过期（来源 ${source}，年龄 ${pos.data?.age_sec ?? cockpit.data?.age_sec ?? "?"}s）`
          }
        />
      )}

      <dl className="flex flex-nowrap divide-x divide-surface-border overflow-x-auto rounded-lg border border-surface-border bg-surface-card">
        {metrics.map(({ label, value, tone }) => (
          <div key={label} className="flex flex-auto shrink-0 items-baseline justify-between gap-2 whitespace-nowrap px-2.5 py-2">
            <dt className="text-[11px] text-slate-500">{label}</dt>
            <dd className={`text-xs font-semibold tabular-nums ${tone ?? "text-slate-200"}`}>{value}</dd>
          </div>
        ))}
      </dl>

      <BreadthLadderCard view={breadth} />

      <Card
        dense
        title="实盘持仓"
        subtitle={<>来源 {source} · <Link to="/micro" className="text-accent hover:underline">查看微观记录</Link></>}
      >
        {positions.length ? <PosTable rows={positions} /> : (
          <div className="py-4 text-center text-sm text-slate-500">当前无持仓</div>
        )}
      </Card>

      <ClosedBooksCard rows={closeBooks} />
    </div>
  );
}

function PosTable({ rows }: { rows: LivePosition[] }) {
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[1080px] text-left text-sm">
        <thead className="text-xs text-slate-500">
          <tr className="border-b border-surface-border">
            <th className="pb-2 pr-3">标的</th>
            <th className="pb-2 pr-3">盈亏</th>
            <th className="pb-2 pr-3">开仓/现价</th>
            <th className="pb-2 pr-3">名义/杠杆</th>
            <th className="pb-2 pr-3">原生止损</th>
            <th className="pb-2 pr-3">距止损</th>
            <th className="pb-2 pr-3">追踪</th>
            <th className="pb-2 pr-3">开仓</th>
            <th className="pb-2">持仓时长</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((p, i) => (
            <tr key={`${p.symbol}-${i}`} className="border-b border-surface-border/60">
              <td className="py-2.5 pr-3 font-medium text-slate-200">
                <BinanceChartLink symbol={p.symbol} label={p.name} />
                {(p.danger ?? 0) >= 100 ? (
                  <Badge tone="bad">无SL</Badge>
                ) : (p.danger ?? 0) > 0 ? (
                  <span className="ml-1"><Badge tone="warn">危{p.danger}</Badge></span>
                ) : null}
                {p.user_managed ? <span className="ml-1"><Badge tone="muted">托管</Badge></span> : null}
              </td>
              <td className={`py-2.5 pr-3 font-mono text-xs ${retTone(p.pnl_usdt)}`}>
                {usd(p.pnl_usdt)} · {pct(p.pnl_pct, 1)}
              </td>
              <td className="py-2.5 pr-3 font-mono text-xs text-slate-400">
                {num(p.entry, 6)} → {num(p.price, 6)}
              </td>
              <td className="py-2.5 pr-3 font-mono text-xs text-slate-400">
                {num(p.notional, 0)}U · {num(p.leverage, 0)}x
              </td>
              <td className="py-2.5 pr-3 font-mono text-xs">
                {p.has_native_sl ? (
                  <span className="text-slate-300">{num(p.native_sl, 6)}</span>
                ) : (
                  <span className="text-status-bad">无</span>
                )}
              </td>
              <td className={`py-2.5 pr-3 font-mono text-xs ${retTone(p.dist_to_sl)}`}>
                {p.dist_to_sl == null ? "—" : pct(p.dist_to_sl, 1)}
              </td>
              <td className="py-2.5 pr-3 text-xs">
                {p.trailing_active ? (
                  <span className="text-status-ok">@{num(p.trailing_stop, 6)}</span>
                ) : (
                  <span className="text-slate-600">—</span>
                )}
              </td>
              <td className="py-2.5 pr-3 text-xs text-slate-500">{time(p.opened_at)}</td>
              <td className="py-2.5 font-mono text-xs text-slate-300">
                {p.opened_at ? dur(Date.now() / 1000 - p.opened_at) : "—"}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
