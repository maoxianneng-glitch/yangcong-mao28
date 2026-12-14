import { useCallback, useEffect, useMemo, useRef, useState, type PointerEvent as ReactPointerEvent, type ReactNode } from "react";
import { useQuery } from "@tanstack/react-query";
import { useSearchParams } from "react-router-dom";
import { api } from "../api";
import { useBreadthSeries } from "../hooks/queries";
import { num, pct, time } from "../lib/format";
import { moveRadarWindow, radarWindow, fullRadarViewport, RADAR_HISTORY, zoomRadarWindow } from "../lib/radarTimeWindow";
import { isBtcAction, TraderActionGroups } from "./TraderEventList";
import type { BreadthSeriesPoint } from "../types";
import type { TraderCandle, TraderEvent, TraderReplay } from "../types/traderResearch";
import { Card } from "./ui";

const intervals = [[60, "1分"], [300, "5分"], [3600, "1小时"], [14_400, "4小时"]] as const;
const chinaTime = new Intl.DateTimeFormat("zh-CN", {
  month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hour12: false, timeZone: "Asia/Shanghai",
});
const controls = "rounded border border-surface-border px-2 py-1 text-xs";
const PAD_LEFT = 14;
const PAD_RIGHT = 62;
const HEIGHT = 322;
const PRICE_TOP = 20;
const PRICE_BOTTOM = 204;
const BREADTH_TOP = 224;
const BREADTH_BOTTOM = 289;

type Marker = { count: number; accounts?: number; name?: string };

function bucket(time: number, step: number) {
  return Math.floor(time / step) * step;
}

function groupCandles(rows: TraderCandle[], step: number, from: number, to: number) {
  const bars = new Map<number, TraderCandle>();
  for (const row of rows) {
    const key = bucket(row.time, step);
    if (row.time < from || row.time > to) continue;
    const bar = bars.get(key);
    if (!bar) bars.set(key, { ...row, time: key });
    else {
      bar.high = Math.max(row.high, bar.high);
      bar.low = Math.min(row.low, bar.low);
      bar.close = row.close;
    }
  }
  return bars;
}

function groupBreadth(rows: BreadthSeriesPoint[], step: number, from: number, to: number) {
  const samples = new Map<number, BreadthSeriesPoint>();
  for (const row of rows) {
    if (row.ts < from || row.ts > to || row.down_ratio == null) continue;
    const key = bucket(row.ts, step);
    if ((samples.get(key)?.ts ?? 0) <= row.ts) samples.set(key, row);
  }
  return samples;
}

export function TraderRadarChart({ fallback }: { fallback: ReactNode }) {
  const [params] = useSearchParams();
  const linkedTime = Number(params.get("at")) || null;
  const [selected, setSelected] = useState<number | null>(linkedTime);
  const [hover, setHover] = useState<number | null>(null);
  const [step, setStep] = useState(60);
  const [viewport, setViewport] = useState(fullRadarViewport);
  const [chosenFilter, setFilter] = useState<string | null>(null);
  const [btcOnly, setBtcOnly] = useState(false);
  const [replayEvent, setReplayEvent] = useState<TraderEvent | null>(null);
  const replayId = replayEvent?.id ?? null;
  const [requestWindow, setRequestWindow] = useState({ start: 0, end: 0 });
  const [pagination, setPagination] = useState({ key: "", offset: 0 });
  const chart = useQuery({ queryKey: ["trader-radar"], queryFn: api.traderRadar, refetchInterval: 30_000 });
  const breadth = useBreadthSeries(24);
  const filter = chosenFilter ?? (linkedTime == null && chart.data?.watch_names?.length ? "watch" : "all");
  const now = chart.data?.as_of ?? 0;
  const { start, end, span, live, earliest, minSpan } = radarWindow(now, viewport, step);
  const firstBar = bucket(start, step);
  const lastBar = bucket(end - 1, step);
  const points = useMemo(() => groupBreadth(breadth.data?.points ?? [], step, start, Math.min(now, end - .001)),
    [breadth.data, step, start, now, end]);
  const bars = useMemo(() => groupCandles(chart.data?.candles ?? [], step, firstBar, Math.min(now, lastBar + step - 1)),
    [chart.data, step, firstBar, lastBar, now]);
  useEffect(() => {
    if (!now) return;
    const timer = window.setTimeout(() => setRequestWindow({ start, end }), 220);
    return () => window.clearTimeout(timer);
  }, [start, end, now]);
  useEffect(() => { setSelected(linkedTime); }, [linkedTime]);
  const pickedBar = selected == null ? null : bucket(selected, step);
  const picked = pickedBar != null && pickedBar >= firstBar && pickedBar <= lastBar ? pickedBar : null;
  const aligned = requestWindow.start === start && requestWindow.end === end;
  const archive = useQuery({
    queryKey: ["trader-window", requestWindow.start, requestWindow.end, step, filter, btcOnly],
    queryFn: () => api.traderWindow(requestWindow.start, requestWindow.end, step, filter, 0, btcOnly),
    enabled: requestWindow.start > 0, refetchInterval: 15_000,
  });
  const detailStart = picked == null ? start : Math.max(picked, start);
  const detailEnd = picked == null ? end : Math.min(picked + step, end);
  const pageKey = [detailStart, detailEnd, step, filter, picked != null || btcOnly].join(":");
  const offset = pagination.key === pageKey ? pagination.offset : 0;
  const pagedRead = picked != null || offset > 0;
  const detail = useQuery({
    queryKey: ["trader-window-detail", detailStart, detailEnd, step, filter, offset, picked != null || btcOnly],
    queryFn: () => api.traderWindow(detailStart, detailEnd, step, filter, offset, picked != null || btcOnly),
    enabled: aligned && pagedRead, refetchInterval: 15_000,
  });
  const replay = useQuery({
    queryKey: ["trader-replay", replayId],
    queryFn: () => api.traderReplay(replayId ?? ""),
    enabled: replayId !== null, refetchInterval: 30_000,
  });
  const showDetail = pagedRead ? detail : archive;
  const visible = aligned ? showDetail.data : undefined;
  const markers = useMemo(() => {
    const groups = new Map<number, Marker>();
    if (!aligned) return groups;
    for (const marker of archive.data?.markers ?? []) groups.set(marker.time, { ...marker });
    for (const event of archive.data?.events ?? []) {
      if (!event.followed || !isBtcAction(event)) continue;
      const marker = groups.get(bucket(event.time, step));
      if (marker && !marker.name) marker.name = event.name;
    }
    return groups;
  }, [aligned, archive.data, step]);
  const display = hover ?? picked;
  const hoverBar = display == null ? undefined : bars.get(display);
  const hoverBreadth = display == null ? undefined : points.get(display);
  const marker = display == null ? undefined : markers.get(display);
  const onReplay = useCallback((event: TraderEvent) => setReplayEvent(event), []);
  const candleState = chart.data?.status.candles;
  const binanceFlow = chart.data?.market_flow[0];
  const latest = chart.data?.candles.at(-1);
  const stale = latest != null && now - latest.time > 180;
  const candleMinutes = chart.data?.candles.filter((row) => row.time >= start && row.time < end).length ?? 0;
  const missingMinutes = Math.max(0, span / 60 - candleMinutes);
  const zoom = useCallback((scale: number, anchor: number) => {
    setHover(null);
    setViewport((view) => zoomRadarWindow(now, view, step, scale, anchor));
  }, [now, step]);

  const pan = useCallback((endTime: number) => {
    setHover(null);
    setViewport((view) => moveRadarWindow(now, view, step, endTime));
  }, [now, step]);

  function resetWindow() {
    setViewport(fullRadarViewport);
    setHover(null);
    setSelected(null);
  }

  if (!chart.data?.candles.length) {
    return <>
      {fallback}
      <div className="text-xs text-slate-500">
        {chart.isLoading ? "正在读取 BTC K 线…" : "BTC K 线暂不可用，当前显示原有下跌占比走势"}
        {candleState?.error ? ` · ${candleState.error}` : ""}
      </div>
    </>;
  }

  return (
    <Card dense>
      <div className="mb-2 flex flex-wrap items-center gap-x-3 gap-y-2">
        <h2 className="text-sm font-semibold text-slate-100">{chart.data?.market || "BTC 永续"}</h2>
        <div className="flex gap-1" aria-label="K 线周期">
          {intervals.map(([value, label]) => <button type="button" key={value} aria-pressed={step === value}
            className={controls + (step === value ? " border-accent text-accent" : " text-slate-400")}
            onClick={() => { setStep(value); setHover(null); }}>{label}</button>)}
        </div>
        <div className="flex gap-1" aria-label="图表缩放">
          <button type="button" aria-label="缩小时间轴" disabled={span >= RADAR_HISTORY}
            className={controls + " min-w-8 disabled:opacity-35"} onClick={() => zoom(1.5, 0.5)}>−</button>
          <button type="button" aria-label="放大时间轴" disabled={span <= minSpan}
            className={controls + " min-w-8 disabled:opacity-35"} onClick={() => zoom(2 / 3, 0.5)}>＋</button>
          <button type="button" className={controls + " text-slate-300"} onClick={resetWindow}>最近 24 小时</button>
        </div>
        <span className={stale ? "text-xs text-status-warn" : "text-xs text-slate-400"}>
          {stale ? "K 线更新延迟" : `更新 ${time(candleState?.updated_at)}`}
        </span>
        {missingMinutes > 1 ? <span className="text-xs text-status-warn">K 线缺 {missingMinutes} 分钟</span> : null}
        {breadth.isError ? <span className="text-xs text-status-warn">下跌占比暂不可用</span> : null}
      </div>
      <div className="grid items-start gap-3 min-[900px]:grid-cols-[minmax(0,1fr)_minmax(14rem,24%)]">
        <div className="min-w-0">
          <div className="flex min-h-8 flex-wrap items-center gap-x-2 text-xs text-slate-400">
            {display == null ? <span>滚轮缩放 · 放大后左右拖动 · 点 K 线看 BTC 动作</span> : <>
              <span>{chinaTime.format(display * 1000)}</span>
              {hoverBar ? <span>开 {num(hoverBar.open, 1)} 高 {num(hoverBar.high, 1)} 低 {num(hoverBar.low, 1)} 收 {num(hoverBar.close, 1)}</span> : null}
              <span className="text-red-300" title={hoverBreadth ? time(hoverBreadth.ts) : undefined}>
                下跌 {pct(hoverBreadth?.down_ratio, 1)}{hoverBreadth?.sample_count ? ` · ${hoverBreadth.down_count}/${hoverBreadth.sample_count}` : ""}
              </span>
              {marker ? <span className="text-accent">{marker.name ? `${marker.name} · ` : ""}{marker.accounts ?? 0} 个账户 · {marker.count} 笔</span> : null}
            </>}
          </div>
          <CandlesAndBreadth bars={bars} points={points} markers={markers} start={start} end={end} step={step}
            hover={hover} selected={picked} onHover={setHover} onSelect={setSelected} onZoom={zoom} onPan={pan} />
          <div className="mt-1 flex flex-wrap items-center gap-x-3 gap-y-1 text-[11px] text-slate-400">
            <span className="tabular-nums">{chinaTime.format(start * 1000)} – {chinaTime.format(Math.min(end, now) * 1000)}</span>
            {span < RADAR_HISTORY ? <>
              <input type="range" aria-label="滑动时间窗口" aria-valuetext={chinaTime.format(start * 1000)}
                className="min-w-20 flex-1 accent-sky-400" min={earliest + span} max={live} step={60}
                value={end} onChange={(event) => pan(Number(event.target.value))} />
              <button type="button" className="text-accent" onClick={() => pan(live)}>到最新</button>
            </> : null}
          </div>
        </div>
        <aside className="border-t border-surface-border pt-2 min-[900px]:border-l min-[900px]:border-t-0 min-[900px]:pl-3 min-[900px]:pt-0">
          <div className="flex flex-wrap items-center justify-between gap-1.5">
            <h3 className="text-xs font-semibold text-slate-200">{picked == null ? end === live ? "最近动作" : "当前时段动作" : "该 K 线的 BTC 动作"}</h3>
            {picked != null ? <button type="button" className="text-xs text-accent" onClick={() => setSelected(null)}>清除选择</button> : null}
          </div>
          <div className="my-2 flex flex-wrap items-center gap-1.5">
            <select aria-label="动作来源" value={filter} onChange={(event) => setFilter(event.target.value)}
              className={controls + " bg-surface-card text-slate-300"}>
              <option value="all">全部观察</option><option value="watch">我的关注</option>
              <option value="whale">巨鲸</option><option value="smart">已验证聪明钱</option>
            </select>
            {picked == null ? <label className="flex items-center gap-1 text-xs text-slate-400">
              <input type="checkbox" checked={btcOnly} onChange={(event) => setBtcOnly(event.target.checked)} />仅 BTC
            </label> : null}
          </div>
          {showDetail.isError ? <div className="py-2 text-xs text-status-warn">该时段动作暂不可用</div>
            : !visible ? <div className="py-2 text-xs text-slate-400">正在读这个时段的归档…</div>
            : <>
              <div className="max-h-72 overflow-auto pr-1">
                <TraderActionGroups events={visible.events} limit={40} onSelect={setSelected} onReplay={onReplay} />
              </div>
              {visible.total > 0 ? <div className="mt-2 flex items-center justify-between gap-1 text-xs text-slate-400">
                <span>已归档 {visible.total.toLocaleString("zh-CN")} 笔</span>
                <div className="flex gap-2">
                  {offset > 0 ? <button type="button" className="text-accent"
                    onClick={() => setPagination({ key: pageKey, offset: offset - 120 })}>上一页</button> : null}
                  {visible.next_offset != null ? <button type="button" className="text-accent"
                    onClick={() => setPagination({ key: pageKey, offset: visible.next_offset ?? 0 })}>下一页</button> : null}
                </div>
              </div> : null}
            </>}
          {replayEvent ? <section className="mt-3 rounded border border-surface-border p-2 text-xs">
            <div className="mb-2 flex items-center justify-between text-slate-200">
              <span>{replayEvent.name} · {replayEvent.action}后</span>
              <button type="button" className="text-accent" onClick={() => setReplayEvent(null)}>收起</button>
            </div>
            {replay.isError ? <span className="text-status-warn">回看暂不可用</span>
              : replay.data ? <ReplayDetails replay={replay.data} /> : <span className="text-slate-400">读取中…</span>}
          </section> : null}
          {visible?.coverage.length ? <details className="mt-2 text-xs text-slate-400">
            <summary className="cursor-pointer">动作来源与覆盖</summary>
            {visible.hl_stream ? <div className={visible.hl_stream.ok ? "text-status-ok" : "text-status-warn"}>
              HL 关注订阅 · {visible.hl_stream.ok ? "已连接" : "等待重连"}
            </div> : null}
            {visible.coverage.map((row) => <div className="mt-1 break-all" key={row.platform + row.trader_id}>
              {row.name} · {row.coverage}{row.checked_at ? ` · 核对 ${chinaTime.format(row.checked_at * 1000)}` : ""}
              {row.gap_at ? <div className="text-status-warn">断线区间回补中</div> : null}
              {row.first_record != null && row.last_record != null ? <div className="text-slate-500">
                本窗已记录 {row.records} 笔 · {chinaTime.format(row.first_record * 1000)} 至 {chinaTime.format(row.last_record * 1000)}
              </div> : null}
            </div>)}
          </details> : null}
          {filter === "watch" && chart.data?.watch_names?.length ? <p className="mt-2 break-words text-xs text-slate-400">
            已关注 {chart.data.watch_names.slice(0, 4).join(" · ")}
            {chart.data.watch_names.length > 4 ? ` 等 ${chart.data.watch_names.length} 人` : ""}
          </p> : null}
          {binanceFlow ? <details className="mt-2 border-t border-surface-border pt-2 text-xs text-slate-400">
            <summary className="cursor-pointer">市场参考 · 币安 BTC 24 小时汇总</summary>
            <div className="mt-1" title={time(binanceFlow.time)}>
              多 {num(binanceFlow.long / 1e6, 1)} 百万 · 空 {num(binanceFlow.short / 1e6, 1)} 百万 USDT
            </div>
          </details> : null}
        </aside>
      </div>
    </Card>
  );
}

function ReplayDetails({ replay }: { replay: TraderReplay }) {
  if (!replay.results.length) return <p className="text-slate-400">{replay.state}</p>;
  return <div className="space-y-1.5 text-slate-400">
    <p>{replay.market} · {replay.anchor ? chinaTime.format(replay.anchor * 1000) : "—"} 起算</p>
    <p>此前 15 分钟同向账户 {replay.accounts ?? 0} 个</p>
    {replay.results.map((result) => <div className="border-t border-surface-border pt-1" key={result.minutes}>
      <div>{result.minutes} 分钟 · {result.directional == null ? result.status : `按动作方向 ${pct(result.directional, 2)}`}</div>
      <div>{result.baseline == null ? `对照样本不足（${result.samples}）`
        : `相似行情中位数 ${pct(result.baseline, 2)} · ${result.samples} 段`}</div>
    </div>)}
  </div>;
}

function CandlesAndBreadth({ bars, points, markers, start, end, step, hover, selected, onHover, onSelect, onZoom, onPan }: {
  bars: Map<number, TraderCandle>; points: Map<number, BreadthSeriesPoint>; markers: Map<number, Marker>;
  start: number; end: number; step: number; hover: number | null; selected: number | null;
  onHover: (time: number | null) => void; onSelect: (time: number | null) => void;
  onZoom: (scale: number, anchor: number) => void; onPan: (end: number) => void;
}) {
  const ref = useRef<HTMLCanvasElement>(null);
  const drag = useRef<{ id: number; startX: number; end: number; secondsPerPixel: number; moved: boolean } | null>(null);
  const wheelRemainder = useRef(0);
  const [width, setWidth] = useState(0);
  useEffect(() => {
    const node = ref.current;
    if (!node) return;
    setWidth(node.clientWidth);
    const observer = new ResizeObserver(() => setWidth(node.clientWidth));
    observer.observe(node);
    return () => observer.disconnect();
  }, []);

  const plotWidth = Math.max(1, width - PAD_LEFT - PAD_RIGHT);
  const secondsPerPixel = (end - start) / plotWidth;
  const x = (stamp: number) => PAD_LEFT + (stamp - start) / secondsPerPixel;
  const center = (stamp: number) => (Math.max(stamp, start) + Math.min(stamp + step, end)) / 2;
  const fromX = (offset: number) => bucket(start + Math.min(plotWidth - 0.001, Math.max(0, offset - PAD_LEFT)) * secondsPerPixel, step);
  const active = hover ?? selected;

  useEffect(() => {
    const canvas = ref.current;
    if (!canvas || !width) return;
    const wheel = (event: WheelEvent) => {
      if (!event.deltaY && !event.deltaX) return;
      event.preventDefault();
      const unit = event.deltaMode === 1 ? 16 : 1;
      if (event.shiftKey || Math.abs(event.deltaX) > Math.abs(event.deltaY)) {
        const shift = wheelRemainder.current + (event.deltaX || event.deltaY) * unit * secondsPerPixel;
        const fullMinutes = Math.trunc(shift / 60) * 60;
        wheelRemainder.current = shift - fullMinutes;
        if (fullMinutes) onPan(end + fullMinutes);
        return;
      }
      const anchor = (event.clientX - canvas.getBoundingClientRect().left - PAD_LEFT) / plotWidth;
      const delta = event.deltaY * unit;
      onZoom(Math.exp(Math.max(-300, Math.min(300, delta)) * 0.003), anchor);
    };
    canvas.addEventListener("wheel", wheel, { passive: false });
    return () => canvas.removeEventListener("wheel", wheel);
  }, [end, onPan, onZoom, plotWidth, secondsPerPixel, width]);

  function startDrag(event: ReactPointerEvent<HTMLCanvasElement>) {
    if (!event.isPrimary || event.button !== 0) return;
    event.currentTarget.setPointerCapture(event.pointerId);
    drag.current = { id: event.pointerId, startX: event.clientX, end, secondsPerPixel, moved: false };
  }

  function movePointer(event: ReactPointerEvent<HTMLCanvasElement>) {
    const current = drag.current;
    if (current?.id === event.pointerId) {
      const delta = event.clientX - current.startX;
      if (Math.abs(delta) > 5 || current.moved) {
        current.moved = true;
        onPan(current.end - delta * current.secondsPerPixel);
      }
    } else if (event.pointerType === "mouse") {
      onHover(fromX(event.clientX - event.currentTarget.getBoundingClientRect().left));
    }
  }

  function endDrag(event: ReactPointerEvent<HTMLCanvasElement>) {
    const current = drag.current;
    if (current?.id !== event.pointerId) return;
    drag.current = null;
    if (!current.moved) onSelect(fromX(event.clientX - event.currentTarget.getBoundingClientRect().left));
  }

  useEffect(() => {
    const canvas = ref.current;
    if (!canvas || !width) return;
    const ratio = Math.min(window.devicePixelRatio || 1, 3);
    canvas.width = Math.round(width * ratio);
    canvas.height = Math.round(HEIGHT * ratio);
    const ctx = canvas.getContext("2d");
    if (!ctx) return;
    ctx.scale(ratio, ratio);
    const data = [...bars.values()];
    if (!data.length) {
      ctx.font = "12px system-ui";
      ctx.fillStyle = "#94a3b8";
      ctx.fillText("这段时间暂无 K 线", PAD_LEFT, 24);
      return;
    }
    const low = Math.min(...data.map((bar) => bar.low));
    const high = Math.max(...data.map((bar) => bar.high));
    const span = Math.max(high - low, .01);
    const min = low - span * .04;
    const max = high + span * .04;
    const y = (price: number) => PRICE_BOTTOM - (price - min) / (max - min) * (PRICE_BOTTOM - PRICE_TOP);
    const by = (value: number) => BREADTH_BOTTOM - value * (BREADTH_BOTTOM - BREADTH_TOP);

    ctx.font = "10px system-ui";
    ctx.strokeStyle = "#283649";
    ctx.fillStyle = "#94a3b8";
    ctx.beginPath();
    for (let i = 0; i <= 4; i++) {
      const price = min + (max - min) * i / 4;
      const py = y(price);
      ctx.moveTo(PAD_LEFT, py);
      ctx.lineTo(width - PAD_RIGHT, py);
      ctx.fillText(num(price, 1), width - PAD_RIGHT + 5, py + 3);
    }
    for (const value of [0, .5, 1]) {
      const py = by(value);
      ctx.moveTo(PAD_LEFT, py);
      ctx.lineTo(width - PAD_RIGHT, py);
      ctx.fillText(pct(value, 0), width - PAD_RIGHT + 5, py + 3);
    }
    ctx.stroke();
    ctx.fillStyle = "#fca5a5";
    ctx.fillText("下跌占比", PAD_LEFT, BREADTH_TOP - 6);

    const body = Math.min(13, Math.max(.55, step / secondsPerPixel * .65));
    for (const bar of data) {
      const cx = x(center(bar.time));
      const color = bar.close >= bar.open ? "#2dd4bf" : "#fb7185";
      ctx.strokeStyle = ctx.fillStyle = color;
      ctx.lineWidth = Math.min(1, body);
      ctx.beginPath();
      ctx.moveTo(cx, y(bar.high));
      ctx.lineTo(cx, y(bar.low));
      ctx.stroke();
      ctx.fillRect(cx - body / 2, y(Math.max(bar.close, bar.open)), body, Math.max(1, Math.abs(y(bar.close) - y(bar.open))));
    }

    ctx.strokeStyle = "#fb7185";
    ctx.lineWidth = 1.3;
    ctx.beginPath();
    let last: number | null = null;
    for (const [key, point] of [...points.entries()].sort((a, b) => a[0] - b[0])) {
      const py = by(point.down_ratio ?? 0);
      if (last === null || key - last > step) ctx.moveTo(x(center(key)), py);
      else ctx.lineTo(x(center(key)), py);
      last = key;
    }
    ctx.stroke();
    ctx.fillStyle = "#38bdf8";
    let lastLabelEnd = PAD_LEFT;
    for (const [stamp, marker] of [...markers.entries()].sort((a, b) => a[0] - b[0])) {
      const bar = bars.get(stamp);
      if (!bar) continue;
      const cx = x(center(stamp));
      const cy = Math.max(12, y(bar.high) - 6);
      ctx.beginPath();
      ctx.arc(cx, cy, marker.count > 1 ? 3.5 : 2.5, 0, Math.PI * 2);
      ctx.fill();
      const label = marker.name ? Array.from(marker.name).slice(0, 8).join("") : marker.count > 1 ? `×${marker.count}` : "";
      const labelWidth = ctx.measureText(label).width;
      if (label && cx > lastLabelEnd + 8 && cx + labelWidth < width - PAD_RIGHT) {
        ctx.fillText(label, cx + 5, cy - 5);
        lastLabelEnd = cx + labelWidth + 5;
      }
    }
    ctx.fillStyle = "#94a3b8";
    const labels = width < 490 ? 2 : 4;
    for (let i = 0; i <= labels; i++) {
      const stamp = start + (end - start) * i / labels;
      ctx.textAlign = i === 0 ? "left" : i === labels ? "right" : "center";
      ctx.fillText(chinaTime.format(stamp * 1000), x(stamp), HEIGHT - 8);
    }
  }, [width, secondsPerPixel, step, start, end, bars, points, markers]);

  return <div className="relative">
    <canvas ref={ref} className="block w-full touch-pan-y cursor-grab rounded bg-black/10 outline-accent active:cursor-grabbing"
    style={{ height: HEIGHT }} tabIndex={0} role="img" aria-label="BTC K 线和下跌占比，点击或用左右方向键选择时段"
    onPointerDown={startDrag} onPointerMove={movePointer} onPointerUp={endDrag}
    onPointerCancel={() => { drag.current = null; }}
    onLostPointerCapture={() => { drag.current = null; }}
    onPointerLeave={() => onHover(null)}
    onKeyDown={(event) => {
      if (event.key === "+" || event.key === "-" || event.key === "=") {
        event.preventDefault();
        onZoom(event.key === "-" ? 1.5 : 2 / 3, 0.5);
      } else if (event.key === "ArrowLeft" || event.key === "ArrowRight") {
        event.preventDefault();
        const direction = event.key === "ArrowLeft" ? -1 : 1;
        if (event.shiftKey) onPan(end + direction * (end - start) / 4);
        else {
          onHover(null);
          const last = bucket(end - 1, step);
          onSelect(Math.min(last, Math.max(bucket(start, step), (selected ?? last) + direction * step)));
        }
      }
    }} />
    {active != null && width > 0 && active + step > start && active < end ?
      <div aria-hidden className="pointer-events-none absolute w-px border-l border-dashed border-sky-300/80"
        style={{ left: x(center(active)), top: 8, height: BREADTH_BOTTOM - 8 }} /> : null}
  </div>;
}
