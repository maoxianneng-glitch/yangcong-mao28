import { Card } from "./ui";
import { BinanceChartLink } from "./BinanceChartLink";
import { SortTh } from "./SortTh";
import { useTableSort } from "../hooks/useTableSort";
import { dur, frameReasonLabel, num, pct, retTone, time, usd } from "../lib/format";
import type { CloseBookRow } from "../types";

function pnlLine(p: CloseBookRow): string {
  if (p.pnl_usdt == null) return pct(p.pnl_pct, 1);
  return `${usd(p.pnl_usdt)} · ${pct(p.pnl_pct, 1)}`;
}

function closeBookValue(p: CloseBookRow, key: string): unknown {
  if (key === "symbol") return p.symbol;
  if (key === "pnl") return p.pnl_usdt ?? p.pnl_pct ?? null;
  if (key === "entry") return p.entry_price ?? null;
  if (key === "reason") return p.reason ?? "";
  if (key === "hold") return p.hold_seconds ?? null;
  if (key === "closed") return p.closed_at ?? null;
  return null;
}

export function ClosedBooksCard({ rows }: { rows: CloseBookRow[] }) {
  const live = [...rows]
    .filter((r) => r.book === "live")
    .sort((a, b) => (Number(b.closed_at) || 0) - (Number(a.closed_at) || 0))
    .slice(0, 20);
  const { sorted, sort, toggle } = useTableSort(live, closeBookValue);

  return (
    <Card dense title="已平仓" subtitle="实盘 OMS · 点币名开币安图 · 点列名排序这 20 笔">
      {live.length === 0 ? (
        <div className="py-4 text-center text-sm text-slate-500">暂无平仓记录</div>
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full min-w-[900px] text-left text-sm">
            <thead className="text-[10px] text-slate-500">
              <tr className="border-b border-surface-border/70">
                <SortTh label="标的" sortKey="symbol" sort={sort} onToggle={toggle} className="pb-1.5 pr-3 font-normal" />
                <SortTh label="盈亏" sortKey="pnl" sort={sort} onToggle={toggle} className="pb-1.5 pr-3 font-normal" />
                <SortTh label="开仓 → 平仓" sortKey="entry" sort={sort} onToggle={toggle} className="pb-1.5 pr-3 font-normal" />
                <SortTh label="原因" sortKey="reason" sort={sort} onToggle={toggle} className="pb-1.5 pr-3 font-normal" />
                <SortTh label="持仓" sortKey="hold" sort={sort} onToggle={toggle} className="pb-1.5 pr-3 font-normal" />
                <SortTh label="平仓时间" sortKey="closed" sort={sort} onToggle={toggle} className="pb-1.5 font-normal" />
              </tr>
            </thead>
            <tbody>
              {sorted.map((p, i) => {
                const pnlTone = p.pnl_usdt != null ? retTone(p.pnl_usdt) : retTone(p.pnl_pct);
                return (
                  <tr
                    key={`cb-live-${p.candidate_id || p.symbol}-${p.closed_at}-${i}`}
                    className="border-b border-surface-border/40"
                  >
                    <td className="py-2 pr-3 font-medium">
                      <BinanceChartLink symbol={p.symbol} />
                    </td>
                    <td className={`py-2 pr-3 font-mono text-xs ${pnlTone}`}>{pnlLine(p)}</td>
                    <td className="py-2 pr-3 font-mono text-xs text-slate-400">
                      {num(p.entry_price, 6)} → {num(p.exit_price, 6)}
                    </td>
                    <td className="py-2 pr-3 text-xs text-slate-400">
                      {p.reason ? frameReasonLabel(p.reason) : "—"}
                    </td>
                    <td className="py-2 pr-3 font-mono text-xs text-slate-500">
                      {p.hold_seconds ? dur(p.hold_seconds) : "—"}
                    </td>
                    <td className="py-2 text-xs text-slate-500">{time(p.closed_at)}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
    </Card>
  );
}
