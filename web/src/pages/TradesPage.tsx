import { Badge, Card, ErrorBox, Loading, Metric } from "../components/ui";
import { BinanceChartLink } from "../components/BinanceChartLink";
import { SortTh } from "../components/SortTh";
import { useTrades } from "../hooks/queries";
import { useTableSort } from "../hooks/useTableSort";
import { dur, num, pct, retTone, time, usd } from "../lib/format";
import type { MergedTrade, Trade } from "../types";

const ACTION_LABEL: Record<string, string> = {
  open: "开仓",
  stack: "加仓",
  close: "平仓",
};

function actionTone(a: string): "ok" | "warn" | "accent" | "muted" {
  if (a === "open") return "accent";
  if (a === "stack") return "warn";
  if (a === "close") return "muted";
  return "muted";
}

export function TradesPage() {
  const q = useTrades(300);
  if (q.isLoading) return <Loading />;
  if (q.error) return <ErrorBox message={String(q.error)} />;
  if (q.data?.error) return <ErrorBox message={q.data.error} />;

  const trades = q.data?.trades ?? [];
  const merged = q.data?.merged ?? [];
  const stats = q.data?.stats ?? {};

  const closed = merged.filter((m) => !m.open && typeof m.pnl_usdt === "number");
  const realized = closed.reduce((a, t) => a + (t.pnl_usdt ?? 0), 0);
  const wins = closed.filter((t) => (t.pnl_usdt ?? 0) > 0).length;
  const winRate = closed.length ? wins / closed.length : null;
  const avgHold = closed.length
    ? closed.reduce((a, t) => a + (t.hold_seconds ?? 0), 0) / closed.length
    : null;

  return (
    <div className="space-y-3">
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Metric
          dense
          label="已实现盈亏"
          value={usd(realized)}
          tone={retTone(realized)}
        />
        <Metric
          dense
          label="胜率"
          value={winRate === null ? "—" : pct(winRate, 0)}
          tone={winRate !== null && winRate >= 0.5 ? "text-status-ok" : "text-slate-100"}
        />
        <Metric dense label="平仓" value={`${wins}/${closed.length}`} />
        <Metric dense label="平均持仓" value={dur(avgHold)} />
      </div>

      {Object.keys(stats).length > 0 ? (
        <div className="grid gap-2 sm:grid-cols-2 lg:grid-cols-3">
          {Object.entries(stats).map(([k, s]) => (
            <Card key={k} dense title={k}>
              <div className="grid grid-cols-3 gap-2 text-center text-sm">
                <div>
                  <div className="text-[10px] text-slate-500">笔数</div>
                  <div className="font-mono text-slate-200">{s.count}</div>
                </div>
                <div>
                  <div className="text-[10px] text-slate-500">胜率</div>
                  <div className="font-mono text-slate-200">
                    {s.win_rate == null ? "—" : pct(s.win_rate, 0)}
                  </div>
                </div>
                <div>
                  <div className="text-[10px] text-slate-500">已实现</div>
                  <div className={`font-mono ${retTone(s.realized)}`}>{usd(s.realized)}</div>
                </div>
              </div>
            </Card>
          ))}
        </div>
      ) : null}

      <Card dense title="合并交易" subtitle="开+加+平合成一笔">
        {merged.length === 0 ? (
          <div className="py-4 text-center text-sm text-slate-500">暂无合并记录</div>
        ) : (
          <MergedTable rows={merged} />
        )}
      </Card>

      <Card dense title="原始流水" subtitle="trades.jsonl">
        {trades.length === 0 ? (
          <div className="py-4 text-center text-sm text-slate-500">暂无成交记录</div>
        ) : (
          <RawTable rows={trades} />
        )}
      </Card>
    </div>
  );
}

function mergedValue(m: MergedTrade, key: string): unknown {
  if (key === "symbol") return m.symbol;
  if (key === "kind") return m.kind;
  if (key === "opened") return m.opened_at ?? null;
  if (key === "price") return m.entry_price ?? null;
  if (key === "pnl") return m.pnl_usdt ?? m.pnl_pct ?? null;
  if (key === "hold") return m.hold_seconds ?? null;
  if (key === "adds") return m.adds ?? 0;
  if (key === "reason") return m.reason ?? "";
  return null;
}

function rawValue(t: Trade, key: string): unknown {
  if (key === "ts") return t.ts ?? t.event_ts_s ?? null;
  if (key === "symbol") return t.symbol;
  if (key === "action") return t.action;
  if (key === "price") return t.action === "close" ? (t.exit_price ?? null) : (t.entry_price ?? null);
  if (key === "pnl") return t.pnl_usdt ?? t.pnl_pct ?? null;
  if (key === "hold") return t.hold_seconds ?? null;
  if (key === "reason") return t.action === "close" ? (t.reason ?? "") : (t.execution_method ?? t.entry_type ?? "");
  return null;
}

function MergedTable({ rows }: { rows: MergedTrade[] }) {
  const { sorted, sort, toggle } = useTableSort(rows, mergedValue);
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[900px] text-left text-sm">
        <thead className="text-xs text-slate-500">
          <tr className="border-b border-surface-border">
            <SortTh label="标的" sortKey="symbol" sort={sort} onToggle={toggle} />
            <SortTh label="类型" sortKey="kind" sort={sort} onToggle={toggle} />
            <SortTh label="开/平" sortKey="opened" sort={sort} onToggle={toggle} />
            <SortTh label="价" sortKey="price" sort={sort} onToggle={toggle} />
            <SortTh label="盈亏" sortKey="pnl" sort={sort} onToggle={toggle} />
            <SortTh label="持仓" sortKey="hold" sort={sort} onToggle={toggle} />
            <SortTh label="加仓" sortKey="adds" sort={sort} onToggle={toggle} />
            <SortTh label="原因" sortKey="reason" sort={sort} onToggle={toggle} className="pb-2 font-normal" />
          </tr>
        </thead>
        <tbody>
          {sorted.map((m) => (
            <tr
              key={`${m.symbol}-${m.opened_at ?? m.opened_str ?? "na"}-${m.closed_at ?? (m.open ? "open" : "closed")}`}
              className="border-b border-surface-border/60"
            >
              <td className="py-2.5 pr-3 font-medium text-slate-200">
                <BinanceChartLink symbol={m.symbol} />
                {m.open ? <span className="ml-1"><Badge tone="accent">持仓中</Badge></span> : null}
                {m.dry_run ? <span className="ml-1 text-[9px] text-slate-600">模拟</span> : null}
              </td>
              <td className="py-2.5 pr-3 text-xs text-slate-400">{m.kind}</td>
              <td className="py-2.5 pr-3 text-xs text-slate-500">
                {m.opened_str ?? time(m.opened_at ?? undefined)}
                <br />
                {m.closed_str ?? (m.open ? "—" : time(m.closed_at ?? undefined))}
              </td>
              <td className="py-2.5 pr-3 font-mono text-xs text-slate-400">
                {num(m.entry_price, 6)} → {num(m.exit_price, 6)}
              </td>
              <td className={`py-2.5 pr-3 font-mono text-xs ${retTone(m.pnl_usdt)}`}>
                {m.pnl_usdt == null ? "—" : `${usd(m.pnl_usdt)} · ${pct(m.pnl_pct)}`}
              </td>
              <td className="py-2.5 pr-3 text-xs text-slate-500">{dur(m.hold_seconds)}</td>
              <td className="py-2.5 pr-3 font-mono text-xs text-slate-400">{m.adds ?? 0}</td>
              <td className="py-2.5 text-xs text-slate-500">{m.reason ?? "—"}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function RawTable({ rows }: { rows: Trade[] }) {
  const { sorted, sort, toggle } = useTableSort(rows, rawValue);
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[900px] text-left text-sm">
        <thead className="text-xs text-slate-500">
          <tr className="border-b border-surface-border">
            <SortTh label="时间" sortKey="ts" sort={sort} onToggle={toggle} />
            <SortTh label="标的" sortKey="symbol" sort={sort} onToggle={toggle} />
            <SortTh label="动作" sortKey="action" sort={sort} onToggle={toggle} />
            <SortTh label="价格" sortKey="price" sort={sort} onToggle={toggle} />
            <SortTh label="盈亏" sortKey="pnl" sort={sort} onToggle={toggle} />
            <SortTh label="持仓" sortKey="hold" sort={sort} onToggle={toggle} />
            <SortTh label="原因/方式" sortKey="reason" sort={sort} onToggle={toggle} className="pb-2 font-normal" />
          </tr>
        </thead>
        <tbody>
          {sorted.map((t) => {
            const isClose = t.action === "close";
            const px = isClose ? t.exit_price : t.entry_price;
            const rowKey = `${t.ts ?? t.event_ts_s ?? 0}-${t.symbol}-${t.action}`;
            return (
              <tr key={rowKey} className="border-b border-surface-border/60">
                <td className="py-2.5 pr-3 text-xs text-slate-500">{t.ts_str ?? time(t.ts)}</td>
                <td className="py-2.5 pr-3 font-medium text-slate-200">
                  <BinanceChartLink symbol={t.symbol} />
                </td>
                <td className="py-2.5 pr-3">
                  <Badge tone={actionTone(t.action)}>{ACTION_LABEL[t.action] ?? t.action}</Badge>
                </td>
                <td className="py-2.5 pr-3 font-mono text-slate-300">{num(px, 6)}</td>
                <td className={`py-2.5 pr-3 font-mono ${retTone(t.pnl_usdt)}`}>
                  {isClose ? `${usd(t.pnl_usdt)} · ${pct(t.pnl_pct)}` : "—"}
                </td>
                <td className="py-2.5 pr-3 text-xs text-slate-500">
                  {isClose ? dur(t.hold_seconds) : "—"}
                </td>
                <td className="py-2.5 text-xs text-slate-500">
                  {isClose ? t.reason ?? "—" : (t.execution_method ?? t.entry_type ?? "—").toUpperCase()}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
