import { useEffect, useRef, useState } from "react";
import { BinanceChartLink } from "./BinanceChartLink";
import { Card } from "./ui";
import { useBreadthSeries, useCockpit } from "../hooks/queries";
import { pct, px, retTone, time } from "../lib/format";

export interface BreadthSymbol {
  symbol?: string;
  anchor?: number;
  n?: number;
  next_price?: number | null;
  /** 记下这口锚的时刻（unix 秒） */
  anchored_at?: number | null;
  /** 现价 */
  price?: number | null;
  /** 24h 涨跌幅，比例（-0.03 = -3%） */
  change_24h?: number | null;
}

function anchorClock(ts?: number | null): string {
  if (!ts) return "—";
  const d = new Date(ts * 1000);
  const p = (n: number) => String(n).padStart(2, "0");
  return `${d.getMonth() + 1}/${d.getDate()} ${p(d.getHours())}:${p(d.getMinutes())}`;
}

export interface BreadthView {
  enabled?: boolean;
  observe_only?: boolean;
  regime?: string;
  armed?: boolean;
  down_ratio?: number | null;
  down_3pct_ratio?: number | null;
  down_5pct_ratio?: number | null;
  median_24h_pct?: number | null;
  sample_count?: number;
  age_sec?: number | null;
  enter_ratio?: number;
  release_ratio?: number;
  step_pct?: number;
  symbols?: BreadthSymbol[];
  source?: string;
}

export function breadthChip(view: BreadthView | null | undefined): string {
  if (!view) return "收绿 —";
  if (view.enabled === false || view.regime === "off") return "收绿关";
  const ratio = view.down_ratio == null ? "—" : pct(view.down_ratio, 0);
  const n = view.symbols?.length ?? 0;
  if (view.armed && n > 0) return `收绿 ${ratio} · ${n}锚`;
  return `收绿 ${ratio}`;
}

export function breadthChipTone(view: BreadthView | null | undefined): string {
  if (!view || view.regime === "unknown" || view.regime === "off") {
    return "bg-surface-border/50 text-slate-400";
  }
  if (view.armed) return "bg-status-warn/15 text-status-warn";
  return "bg-surface-border/50 text-slate-400";
}

function regimeText(view: BreadthView): string {
  if (view.enabled === false || view.regime === "off") return "开关关着，这一笔照常";
  if (view.observe_only) return view.regime === "unknown" ? "仅观察 · 占比缺失或过期" : "第四次入场仅观察";
  if (view.regime === "unknown") return "没数或过期，这一笔照常，锚不动";
  if (view.regime === "release") return "回到释放线，下一笔清锚并照常";
  if (view.regime === "hot") return view.armed ? "超过进入线，阶梯生效" : "超过进入线";
  if (view.armed) return "中间带，阶梯维持";
  return "中间带，还没武装";
}

function clampPct(value: number): number {
  return Math.min(100, Math.max(0, value * 100));
}

function Meter({ view }: { view: BreadthView }) {
  const enter = view.enter_ratio ?? 0.7;
  const release = view.release_ratio ?? 0.55;
  const ratio = view.down_ratio;
  const label = ratio == null
    ? "收绿占比没数"
    : `收绿占比 ${pct(ratio, 1)}，释放线 ${pct(release, 0)}，进入线 ${pct(enter, 0)}`;
  const live = ratio == null ? "占比没数" : `现 ${pct(ratio, 1)}`;
  return (
    <div className="mb-2" role="img" aria-label={label}>
      <div className="mb-1 text-[11px] font-medium text-slate-100">{live}</div>
      <div className="relative h-2">
        <div className="absolute inset-x-0 top-0.5 h-1.5 rounded bg-surface-border" />
        <span className="absolute top-0 h-2 w-px bg-slate-500" style={{ left: `${clampPct(release)}%` }} />
        <span className="absolute top-0 h-2 w-px bg-slate-500" style={{ left: `${clampPct(enter)}%` }} />
        {ratio != null ? (
          <span className="absolute -top-0.5 h-3 w-0.5 bg-slate-100" style={{ left: `${clampPct(ratio)}%` }} />
        ) : null}
      </div>
      <div className="relative mt-1 h-4 text-[10px] text-slate-500">
        <span className="absolute -translate-x-1/2 whitespace-nowrap" style={{ left: `${clampPct(release)}%` }}>
          放{pct(release, 0)}
        </span>
        <span className="absolute -translate-x-1/2 whitespace-nowrap" style={{ left: `${clampPct(enter)}%` }}>
          进{pct(enter, 0)}
        </span>
      </div>
    </div>
  );
}

export function BreadthLadderCard({ view }: { view: BreadthView | null | undefined }) {
  if (!view) return null;
  const symbols = Array.isArray(view.symbols) ? view.symbols : [];
  const age = view.age_sec == null ? "—" : `${Math.round(view.age_sec)}秒前`;
  return (
    <Card
      dense
      title="收绿阶梯"
      subtitle={
        <>
          {regimeText(view)}
          {` · 样本 ${view.sample_count ?? 0} · 占比 ${age}`}
          {view.median_24h_pct != null ? ` · 中位 ${pct(view.median_24h_pct, 1)}` : ""}
          {` · 跌超3% ${view.down_3pct_ratio == null ? "—" : pct(view.down_3pct_ratio, 0)}`}
          {` · 跌超5% ${view.down_5pct_ratio == null ? "—" : pct(view.down_5pct_ratio, 0)}`}
        </>
      }
    >
      <Meter view={view} />
      {symbols.length === 0 ? (
        <div className="text-xs text-slate-500">这轮还没有记下锚</div>
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs sm:text-sm">
            <thead className="text-[10px] text-slate-500 sm:text-xs">
              <tr className="border-b border-surface-border">
                <th className="pb-1.5 pr-2">币</th>
                <th className="pb-1.5 pr-2">现价</th>
                <th className="pb-1.5 pr-2">时间</th>
                <th className="pb-1.5 pr-2">锚</th>
                <th className="pb-1.5 pr-2">第几笔</th>
                <th className="pb-1.5">再低到</th>
              </tr>
            </thead>
            <tbody>
              {symbols.map((row) => (
                <tr key={row.symbol || row.anchor} className="border-b border-surface-border/60">
                  <td className="py-1.5 pr-2 font-medium">
                    <BinanceChartLink symbol={row.symbol} />
                  </td>
                  <td className="py-1.5 pr-2 tabular-nums">
                    <div>{px(row.price)}</div>
                    <div className={`text-[10px] ${retTone(row.change_24h)}`} title="24小时涨跌幅">
                      {row.change_24h == null ? "—" : pct(row.change_24h, 1)}
                    </div>
                  </td>
                  <td className="py-1.5 pr-2 tabular-nums text-slate-400" title={time(row.anchored_at)}>
                    {anchorClock(row.anchored_at)}
                  </td>
                  <td className="py-1.5 pr-2 tabular-nums">{px(row.anchor)}</td>
                  <td className="py-1.5 pr-2 tabular-nums">{row.n ?? "—"}</td>
                  <td className="py-1.5 tabular-nums">{px(row.next_price)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </Card>
  );
}

function breadthDownCount(view: BreadthView | null | undefined): number | null {
  if (!view || view.down_ratio == null || !view.sample_count) return null;
  return Math.round(view.down_ratio * view.sample_count);
}

function btcPx(value?: number | null): string {
  if (value == null || !Number.isFinite(value) || value <= 0) return "—";
  return value.toLocaleString("en-US", { maximumFractionDigits: value >= 1000 ? 1 : 2 });
}

function clock(ts: number): string {
  const d = new Date(ts * 1000);
  const p = (n: number) => String(n).padStart(2, "0");
  return `${d.getMonth() + 1}/${d.getDate()} ${p(d.getHours())}:${p(d.getMinutes())}`;
}

function DownCountCurve({
  points,
  startTs,
  endTs,
  livePx,
}: {
  points: { ts: number; down_count: number; down_ratio?: number | null; btc_24h_pct?: number | null; btc_last_price?: number | null }[];
  startTs: number;
  endTs: number;
  livePx?: number | null;
}) {
  const boxRef = useRef<HTMLDivElement>(null);
  const [w, setW] = useState(640);
  const [hover, setHover] = useState<number | null>(null);
  useEffect(() => {
    const el = boxRef.current;
    if (!el) return;
    const apply = () => {
      const next = Math.round(el.clientWidth);
      if (next > 0) setW(next);
    };
    apply();
    const observer = new ResizeObserver(apply);
    observer.observe(el);
    return () => observer.disconnect();
  }, []);
  if (points.length < 2) {
    return <div className="py-6 text-center text-xs text-slate-500">还没有曲线</div>;
  }
  const h = 168;
  const padL = 36;
  const padR = 48;
  const padT = 16;
  const padB = 18;
  const innerW = w - padL - padR;
  const innerH = h - padT - padB;
  const spanTs = Math.max(1, endTs - startTs);
  const xOf = (ts: number) => padL + ((ts - startTs) / spanTs) * innerW;
  const counts = points.map((p) => p.down_count);
  const yMin = Math.min(...counts);
  const yMax = Math.max(...counts);
  const span = Math.max(1, yMax - yMin);
  const yOf = (v: number) => padT + ((yMax - v) / span) * innerH;
  const btcVals = points.map((p) => p.btc_24h_pct).filter((v): v is number => v != null);
  const btcMin = btcVals.length ? Math.min(...btcVals) : 0;
  const btcMax = btcVals.length ? Math.max(...btcVals) : 0;
  const btcSpan = Math.max(0.0001, btcMax - btcMin);
  const yBtc = (v: number) => padT + ((btcMax - v) / btcSpan) * innerH;
  const downLine = points.map((p) => `${xOf(p.ts).toFixed(1)},${yOf(p.down_count).toFixed(1)}`).join(" ");
  const btcPts = points.filter((p) => p.btc_24h_pct != null);
  const btcLine = btcPts
    .map((p) => `${xOf(p.ts).toFixed(1)},${yBtc(p.btc_24h_pct as number).toFixed(1)}`)
    .join(" ");
  const lastDown = points[points.length - 1];
  const lastBtc = btcPts.length ? btcPts[btcPts.length - 1] : null;
  const tipX = xOf(lastDown.ts);
  const downTipY = yOf(lastDown.down_count);
  const btcTipY = lastBtc ? yBtc(lastBtc.btc_24h_pct as number) : null;
  const clampY = (y: number) => Math.min(h - padB - 4, Math.max(padT + 11, y));
  let downLabelY = clampY(downTipY - 8);
  let btcLabelY = btcTipY == null ? 0 : clampY(btcTipY + 14);
  if (btcTipY != null && Math.abs(downLabelY - btcLabelY) < 13) {
    btcLabelY = clampY(downLabelY + 14);
  }
  const ratioText = lastDown.down_ratio == null ? "" : `占比 ${pct(lastDown.down_ratio, 1)}`;
  const pxText = btcPx(lastBtc?.btc_last_price ?? livePx);
  const priceText = pxText === "—" ? "" : `价位 ${pxText}`;
  const active = hover == null ? null : points[hover];
  const hoverX = active ? xOf(active.ts) : 0;
  return (
    <div
      ref={boxRef}
      className="relative"
      onMouseLeave={() => setHover(null)}
    >
      <svg
        viewBox={`0 0 ${w} ${h}`}
        className="block h-[168px] w-full"
        preserveAspectRatio="xMinYMin meet"
        role="img"
        aria-label="下跌币数和 BTC 一天曲线"
        onMouseMove={(event) => {
          const rect = event.currentTarget.getBoundingClientRect();
          const x = ((event.clientX - rect.left) / rect.width) * w;
          const ts = startTs + ((x - padL) / innerW) * spanTs;
          let best = 0;
          let bestDist = Infinity;
          points.forEach((p, i) => {
            const dist = Math.abs(p.ts - ts);
            if (dist < bestDist) {
              best = i;
              bestDist = dist;
            }
          });
          setHover(best);
        }}
      >
        <line x1={padL} y1={padT} x2={padL} y2={h - padB} stroke="#334155" />
        <line x1={w - padR} y1={padT} x2={w - padR} y2={h - padB} stroke="#334155" />
        <line x1={padL} y1={h - padB} x2={w - padR} y2={h - padB} stroke="#334155" />
        <text x={4} y={padT + 8} fill="#f87171" fontSize="10">{yMax}</text>
        <text x={4} y={h - padB} fill="#f87171" fontSize="10">{yMin}</text>
        <text x={w - 2} y={padT + 8} fill="#38bdf8" fontSize="10" textAnchor="end">{pct(btcMax, 1)}</text>
        <text x={w - 2} y={h - padB} fill="#38bdf8" fontSize="10" textAnchor="end">{pct(btcMin, 1)}</text>
        <polyline fill="none" stroke="#f87171" strokeWidth="1.5" strokeLinejoin="round" strokeLinecap="round" points={downLine} />
        {btcLine ? <polyline fill="none" stroke="#38bdf8" strokeWidth="1.5" strokeLinejoin="round" strokeLinecap="round" points={btcLine} /> : null}
        <circle cx={tipX} cy={downTipY} r="2.5" fill="#f87171" />
        {ratioText ? (
          <text x={tipX - 6} y={downLabelY} fill="#f87171" fontSize="11" textAnchor="end">{ratioText}</text>
        ) : null}
        {btcTipY != null ? <circle cx={xOf(lastBtc!.ts)} cy={btcTipY} r="2.5" fill="#38bdf8" /> : null}
        {priceText && btcTipY != null ? (
          <text x={xOf(lastBtc!.ts) - 6} y={btcLabelY} fill="#38bdf8" fontSize="11" textAnchor="end">{priceText}</text>
        ) : null}
        {active ? (
          <line x1={hoverX} y1={padT} x2={hoverX} y2={h - padB} stroke="#94a3b8" strokeDasharray="3 2" />
        ) : null}
        <text x={padL} y={h - 4} fill="#64748b" fontSize="10">{clock(startTs)}</text>
        <text x={w - padR} y={h - 4} fill="#64748b" fontSize="10" textAnchor="end">{clock(endTs)}</text>
      </svg>
      {active ? (
        <div
          className="pointer-events-none absolute top-0 z-10 rounded border border-surface-border bg-slate-950/95 px-2 py-1 text-[10px] leading-4 text-slate-200"
          style={{ left: `${Math.min(78, Math.max(8, (hoverX / w) * 100))}%` }}
        >
          <div>{clock(active.ts)}</div>
          <div className="text-red-300">下跌 {active.down_count}{active.down_ratio == null ? "" : `、占比 ${pct(active.down_ratio, 1)}`}</div>
          <div className="text-sky-300">
            BTC 涨幅 {active.btc_24h_pct == null ? "—" : pct(active.btc_24h_pct, 2)}
            {btcPx(active.btc_last_price) === "—" ? "" : `、价位 ${btcPx(active.btc_last_price)}`}
          </div>
        </div>
      ) : null}
    </div>
  );
}


export function DownCountCard({ view }: { view: BreadthView | null | undefined }) {
  const series = useBreadthSeries(24);
  const count = breadthDownCount(view);
  const ratio = view?.down_ratio;
  const points = series.data?.points ?? [];
  const endTs = Date.now() / 1000;
  const startTs = endTs - 24 * 3600;
  const cockpit = useCockpit();
  const snap = (cockpit.data?.snapshot ?? {}) as Record<string, unknown>;
  const lastPoint = points[points.length - 1];
  const livePct = typeof snap.btc_pct_24h === "number" ? snap.btc_pct_24h : lastPoint?.btc_24h_pct;
  const livePx = typeof snap.btc_last_price === "number" && snap.btc_last_price > 0
    ? snap.btc_last_price
    : lastPoint?.btc_last_price;
  const priceText = btcPx(livePx);
  const downText = `下跌币数 ${count == null ? "—" : `${count}/${view?.sample_count ?? "—"}`}、占比 ${ratio == null ? "—" : pct(ratio, 1)}`;
  const btcText = `BTC 涨幅 ${livePct == null ? "—" : pct(livePct, 2)}${priceText === "—" ? "" : `、价位 ${priceText}`}`;
  return (
    <Card dense>
      <h2 className="mb-1.5 overflow-x-auto whitespace-nowrap text-xs font-semibold leading-snug tracking-wide">
        <span className="text-red-300">{downText}</span>
        <span className="text-slate-500">、</span>
        <span className="text-sky-300">{btcText}</span>
      </h2>
      {series.isLoading && points.length === 0 ? (
        <div className="py-6 text-center text-xs text-slate-500">曲线加载中</div>
      ) : series.error ? (
        <div className="py-6 text-center text-xs text-status-bad">曲线没读到</div>
      ) : (
        <DownCountCurve points={points} startTs={startTs} endTs={endTs} livePx={livePx} />
      )}
    </Card>
  );
}
