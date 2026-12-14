import { WallLedgerPanel } from "../components/WallLedgerPanel";

export function WallLedgerPage() {
  return (
    <div className="space-y-3">
      <div className="rounded-lg border border-surface-border bg-surface-card/70 px-3 py-2">
        <div className="text-sm font-semibold text-slate-100">挂单墙</div>
        <div className="mt-0.5 text-[11px] text-slate-500">
          急跌/活跃候选/持仓优先，再覆盖独立预热预算；同帧 Top5/Top20，只研究，不进开单门。
        </div>
      </div>
      <WallLedgerPanel />
    </div>
  );
}
