import { useEffect, useRef, useState } from "react";
import { compactAmount } from "./TraderEventList";
import { retTone } from "../lib/format";
import type { TraderProfile } from "../types/traderResearch";

type Point = [time: number, cumulative: number];

const dateLabel = new Intl.DateTimeFormat("zh-CN", { month: "numeric", day: "numeric", timeZone: "Asia/Shanghai" });
const detailedAmount = new Intl.NumberFormat("en-US", { maximumFractionDigits: 2, signDisplay: "exceptZero" });
const day = 86_400;
const height = 202;
const padding = { left: 10, right: 56, top: 12, bottom: 26 };

function stamp(ts: number) {
  return dateLabel.format(ts * 1000);
}

export function TraderPnlChart({ profile }: { profile: TraderProfile }) {
  const [days, setDays] = useState<30 | 90>(30);
  const metrics = profile.windows?.[days];
  const points = metrics?.curve;
  const asOf = profile.updated_at;
  const full = Boolean(metrics?.complete && metrics.priced_trades === metrics.trades);
  return (
    <section aria-label="累计平仓盈亏" className="space-y-2 rounded-md border border-surface-border bg-black/10 p-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h3 className="text-xs font-semibold text-slate-100">累计平仓盈亏</h3>
        <div aria-label="盈亏周期" className="flex gap-1">
          {([30, 90] as const).map((period) => (
            <button key={period} type="button" onClick={() => setDays(period)} aria-pressed={days === period}
              className={`rounded border px-2 py-1 text-xs ${days === period ? "border-accent/50 text-accent" : "border-surface-border text-slate-400"}`}>
              {period} 天
            </button>
          ))}
        </div>
      </div>
      {points?.length && asOf && metrics?.net != null ? (
        <>
          <div className="flex flex-wrap items-baseline gap-x-3 gap-y-1 text-xs text-slate-400">
            <span className={`text-base font-semibold tabular-nums ${retTone(metrics.net)}`}>
              {metrics.net > 0 ? "+" : metrics.net < 0 ? "−" : ""}{compactAmount(Math.abs(metrics.net))}
            </span>
            <span>{metrics.priced_trades} 笔有盈亏记录</span>
            {!full ? <span className="text-status-warn">仅已覆盖记录</span> : null}
          </div>
          <DailyCurve key={days} points={points} from={asOf - days * day} to={asOf} full={full} />
          <p className="text-[11px] text-slate-400">
            {profile.platform === "hl" ? "扣交易费后的已平仓盈亏" : "币安公开平仓盈亏"} · 每日汇总 · 未计未平仓浮动盈亏
          </p>
        </>
      ) : <p className="py-3 text-xs text-slate-400">
        {points ? "这段时间没有可核对的平仓盈亏"
          : profile.action_coverage?.includes("未接入") ? "未接入该账户的平仓历史"
          : "等待平仓数据刷新"}
      </p>}
    </section>
  );
}

function DailyCurve({ points, from, to, full }: { points: Point[]; from: number; to: number; full: boolean }) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const [width, setWidth] = useState(0);
  const [hoverTime, setHoverTime] = useState<number | null>(null);
  const plotWidth = Math.max(1, width - padding.left - padding.right);
  const plotHeight = height - padding.top - padding.bottom;
  const hover = points.find(([ts]) => ts === hoverTime);
  const x = (ts: number) => padding.left + (ts - from) / (to - from) * plotWidth;

  useEffect(() => {
    const node = canvas.current;
    if (!node) return;
    const observer = new ResizeObserver(() => setWidth(node.clientWidth));
    observer.observe(node);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    const node = canvas.current;
    if (!node || !width) return;
    const dpi = Math.min(window.devicePixelRatio || 1, 3);
    node.width = Math.round(width * dpi);
    node.height = Math.round(height * dpi);
    const ctx = node.getContext("2d");
    if (!ctx) return;
    ctx.scale(dpi, dpi);
    const numbers = points.map(([, value]) => value);
    const rawHigh = Math.max(0, ...numbers);
    const rawLow = Math.min(0, ...numbers);
    const margin = Math.max(rawHigh - rawLow, 2) * .08;
    const high = rawHigh + margin;
    const low = rawLow - margin;
    const y = (value: number) => padding.top + (high - value) / (high - low) * plotHeight;
    ctx.font = "10px system-ui";
    ctx.fillStyle = "#94a3b8";
    ctx.strokeStyle = "#283649";
    for (const value of [...new Set([rawHigh, 0, rawLow])]) {
      const py = y(value);
      ctx.beginPath();
      ctx.setLineDash(value === 0 ? [3, 4] : []);
      ctx.moveTo(padding.left, py);
      ctx.lineTo(width - padding.right, py);
      ctx.stroke();
      const label = Math.abs(value) >= 10_000 ? `${(value / 10_000).toFixed(1)}万` : String(Number(value.toFixed(2)));
      ctx.fillText(label, width - padding.right + 5, py + 3);
    }
    ctx.setLineDash([]);
    ctx.fillText(stamp(from), padding.left, height - 6);
    ctx.textAlign = "right";
    ctx.fillText(stamp(to), width - padding.right, height - 6);
    ctx.textAlign = "left";

    const last = points[points.length - 1];
    const series: Point[] = full ? [[from, 0], ...points, [to, last[1]]] : points;
    ctx.beginPath();
    ctx.strokeStyle = "#38bdf8";
    ctx.lineWidth = 1.8;
    ctx.lineJoin = "round";
    let previous = series[0][1];
    ctx.moveTo(x(series[0][0]), y(previous));
    for (const [ts, value] of series.slice(1)) {
      ctx.lineTo(x(ts), y(previous));
      ctx.lineTo(x(ts), y(value));
      previous = value;
    }
    ctx.stroke();
    ctx.fillStyle = "#7dd3fc";
    ctx.beginPath();
    ctx.arc(x(last[0]), y(last[1]), 2.5, 0, 2 * Math.PI);
    ctx.fill();
  }, [width, plotWidth, plotHeight, points, from, to, full]);

  return (
    <div>
      <div className="relative">
        <canvas ref={canvas} style={{ height }} className="block w-full cursor-crosshair rounded"
          role="img" tabIndex={0} aria-label="每日累计平仓盈亏，用左右方向键逐日查看"
          onPointerMove={(event) => {
            const local = event.clientX - event.currentTarget.getBoundingClientRect().left;
            const target = from + (local - padding.left) / plotWidth * (to - from);
            let closest = points[0];
            for (const point of points) {
              if (Math.abs(point[0] - target) < Math.abs(closest[0] - target)) closest = point;
            }
            setHoverTime(closest[0]);
          }}
          onPointerLeave={() => setHoverTime(null)}
          onBlur={() => setHoverTime(null)}
          onKeyDown={(event) => {
            if (event.key !== "ArrowLeft" && event.key !== "ArrowRight") return;
            event.preventDefault();
            const index = points.findIndex(([ts]) => ts === hoverTime);
            const next = index < 0 ? points.length - 1 : Math.max(0, Math.min(points.length - 1, index + (event.key === "ArrowLeft" ? -1 : 1)));
            setHoverTime(points[next][0]);
          }}
        />
        {hover && width ? <div aria-hidden className="pointer-events-none absolute w-px border-l border-dashed border-sky-300/70"
          style={{ left: x(hover[0]), top: padding.top, height: plotHeight }} /> : null}
      </div>
      <div className="min-h-4 text-[11px] tabular-nums text-slate-300" aria-live="polite">
        {hover ? `${stamp(hover[0])} · 累计 ${detailedAmount.format(hover[1])} USD` : null}
      </div>
    </div>
  );
}
