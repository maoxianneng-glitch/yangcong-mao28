import { useEffect, useMemo, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { Badge, Card, ErrorBox, Loading, Metric, Modal } from "../components/ui";
import { BinanceChartLink } from "../components/BinanceChartLink";
import { useManualHold } from "../hooks/queries";
import { api } from "../api";
import { num, pct, px, retTone, time, usd } from "../lib/format";
import type { ManualHoldItem, ManualHoldOrder, ManualHoldResp } from "../types";

function sourceLabel(source: string): string {
  if (source === "env") return ".env 常驻";
  if (source === "extra") return "成交写入";
  if (source === "both") return ".env + extra";
  return "快照残留";
}

function statusTone(status: string): "ok" | "warn" | "muted" {
  if (status === "position") return "ok";
  if (status === "orders_only") return "warn";
  return "muted";
}

function statusLabel(status: string): string {
  if (status === "position") return "有仓";
  if (status === "orders_only") return "仅挂单";
  return "空闲";
}

async function pollAction(id: string) {
  const started = Date.now();
  while (Date.now() - started < 45_000) {
    await new Promise((r) => setTimeout(r, 1000));
    const got = await api.manualHoldActionStatus(id);
    if (got.status !== "queued" && got.status !== "running") return got;
  }
  return api.manualHoldActionStatus(id);
}

function sideLabel(side: string | null): string {
  if (side === "long") return "多";
  if (side === "short") return "空";
  return "—";
}

function orderSide(side: string): string {
  if (side === "buy") return "买";
  if (side === "sell") return "卖";
  return side || "—";
}

type DialogKind =
  | "add"
  | "reduce"
  | "close"
  | "stop"
  | "trail"
  | "add_margin"
  | "limit_buy"
  | "stop_cancel"
  | "order_cancel"
  | "order_reprice";

type PositionDialogKind = Exclude<DialogKind, "order_cancel" | "order_reprice">;

const POSITION_DIALOG: PositionDialogKind[] = [
  "add", "reduce", "close", "stop", "trail", "add_margin", "limit_buy", "stop_cancel",
];

function isPositionDialog(kind: DialogKind): kind is PositionDialogKind {
  return (POSITION_DIALOG as readonly string[]).includes(kind);
}
type FlatOrder = ManualHoldOrder & {
  symbol: string;
  name: string;
  in_whitelist: boolean;
  mark: number | null;
};

function stepNotionalUsdt(
  symbol: string,
  actions?: {
    add_notional_usdt?: number;
    step_notional_major_usdt?: number;
    step_notional_alt_usdt?: number;
    step_notional_majors?: string[];
  },
): number {
  const base = symbol.replace("/USDT:USDT", "").toUpperCase();
  const majors = actions?.step_notional_majors ?? ["BTC", "SPCX"];
  if (majors.includes(base)) return Number(actions?.step_notional_major_usdt ?? 1000);
  return Number(actions?.step_notional_alt_usdt ?? actions?.add_notional_usdt ?? 100);
}

function flattenOrders(items: ManualHoldItem[]): FlatOrder[] {
  const out: FlatOrder[] = [];
  for (const row of items) {
    for (const order of [...row.conditional_orders, ...row.open_orders]) {
      out.push({
        ...order,
        symbol: row.symbol,
        name: row.name,
        in_whitelist: row.in_whitelist,
        mark: row.mark,
      });
    }
  }
  return out;
}

function orderKindLabel(order: ManualHoldOrder): string {
  if (order.stop_price != null || String(order.type || "").includes("stop")) {
    return order.kind === "algo" ? "止损 / Algo" : "止损";
  }
  if (order.kind === "algo") return "条件单";
  if (order.type) return `限价${orderSide(order.side)}`;
  return "挂单";
}

function orderPrice(order: ManualHoldOrder): number | null {
  return order.stop_price ?? order.limit_price;
}

function liveStopPrice(row: ManualHoldItem): number | null {
  const orders = [...(row.conditional_orders ?? []), ...(row.open_orders ?? [])];
  const prices: number[] = [];
  for (const order of orders) {
    if (order.stop_price == null || !(order.stop_price > 0)) continue;
    const side = String(order.side || "").toLowerCase();
    if (row.side === "long" && side && side !== "sell") continue;
    if (row.side === "short" && side && side !== "buy") continue;
    prices.push(order.stop_price);
  }
  if (prices.length) return Math.max(...prices);
  if (row.trail_stop != null && row.trail_stop > 0) return row.trail_stop;
  return null;
}

function stopRemainRatio(row: ManualHoldItem): number | null {
  const stop = liveStopPrice(row);
  const mark = row.mark;
  if (stop == null || stop <= 0 || mark == null || mark <= 0) return null;
  if (row.side === "short") return (stop - mark) / mark;
  return (mark - stop) / mark;
}

function stopSummary(rows: ManualHoldItem[]): string {
  const ordered = [...rows].sort((a, b) => a.name.localeCompare(b.name));
  return ordered
    .map((row) => {
      const stop = liveStopPrice(row);
      return `${row.name} ${stop != null ? px(stop) : "无"}`;
    })
    .join(" · ");
}

function PnlCurve({ curve }: { curve?: ManualHoldResp["pnl_curve"] }) {
  const points = curve?.points ?? [];
  const realized = curve?.realized_usdt ?? 0;
  const addN = points.filter((p) => p.kind === "add").length;
  const closeN = points.length - addN;
  const w = 640;
  const h = 110;
  const padL = 44;
  const padR = 16;
  const padT = 16;
  const padB = 14;
  if (points.length === 0) {
    return (
      <Card dense title="手动盈亏" subtitle="加仓和平仓各记一点">
        <div className="py-3 text-center text-xs text-slate-500">还没有手动加仓或平仓</div>
      </Card>
    );
  }
  const series = [{ ts: 0, kind: "close", symbol: "", name: "", price: 0, pnl_usdt: 0, cum: 0, adds: 0 }, ...points];
  const cums = series.map((p) => p.cum);
  const rawMin = Math.min(0, ...cums);
  const rawMax = Math.max(0, ...cums);
  const padY = Math.max((rawMax - rawMin) * 0.18, Math.abs(realized) * 0.08, 1);
  const yMin = rawMin - padY;
  const yMax = rawMax + padY;
  const span = yMax - yMin || 1;
  const innerW = w - padL - padR;
  const innerH = h - padT - padB;
  const yOf = (v: number) => padT + ((yMax - v) / span) * innerH;
  const coords = series.map((p, i) => {
    const x = padL + (i / Math.max(1, series.length - 1)) * innerW;
    return { x, y: yOf(p.cum), p, origin: i === 0 };
  });
  const line = coords.map((c) => `${c.x},${c.y}`).join(" ");
  const zeroY = yOf(0);
  const last = coords[coords.length - 1];
  const area = `${coords[0].x},${zeroY} ${line} ${last.x},${zeroY}`;
  const up = realized >= 0;
  const stroke = up ? "#4ade80" : "#f87171";
  const fill = up ? "rgba(34,197,94,0.16)" : "rgba(239,68,68,0.16)";
  const labelY = Math.min(h - 6, Math.max(11, last.y + (up ? -8 : 14)));
  return (
    <Card
      dense
      title="手动盈亏"
      subtitle={`累计 ${usd(realized)} · 加仓 ${addN} · 平仓 ${closeN}`}
    >
      <svg viewBox={`0 0 ${w} ${h}`} className="h-[110px] w-full" role="img" aria-label="手动仓仓位变化累计盈亏">
        <line x1={padL} y1={zeroY} x2={w - padR} y2={zeroY} stroke="#334155" strokeDasharray="3 3" />
        <text x={4} y={zeroY + 3} fill="#64748b" fontSize="9">0</text>
        <polygon points={area} fill={fill} />
        <polyline fill="none" stroke={stroke} strokeWidth="2.5" points={line} />
        {coords.filter((c) => !c.origin).map((c, i) => (
          <circle
            key={`${c.p.ts}-${c.p.symbol}-${i}`}
            cx={c.x}
            cy={c.y}
            r="4"
            fill={c.p.kind === "add" ? "#38bdf8" : c.p.pnl_usdt >= 0 ? "#4ade80" : "#f87171"}
            stroke="#0f172a"
            strokeWidth="1"
          >
            <title>
              {c.p.kind === "add"
                ? `${c.p.name} 加仓 ${px(c.p.price)}`
                : `${c.p.name} 平仓 ${usd(c.p.pnl_usdt)}`}
            </title>
          </circle>
        ))}
        <text x={Math.min(last.x + 8, w - padR - 4)} y={labelY} fill={stroke} fontSize="11">
          {usd(realized)}
        </text>
      </svg>
      <div className="mt-1 truncate text-[10px] text-slate-500">
        {points[points.length - 1].kind === "add"
          ? `最近 ${points[points.length - 1].name} 加仓 ${px(points[points.length - 1].price)}`
          : `最近 ${points[points.length - 1].name} 平仓 ${usd(points[points.length - 1].pnl_usdt)}`}
      </div>
      <div className="mt-2 max-h-40 overflow-auto text-[11px]">
        {[...points].reverse().slice(0, 12).map((p, i) => (
          <div key={`${p.ts}-${p.symbol}-${i}`} className="flex items-center gap-2 border-t border-slate-800/80 py-1">
            <span className="w-36 shrink-0 text-slate-500">{time(p.ts)}</span>
            <span className="w-20 shrink-0">{p.name}</span>
            <span className={`w-10 shrink-0 ${p.kind === "add" ? "text-sky-400" : p.pnl_usdt >= 0 ? "text-emerald-400" : "text-red-400"}`}>
              {p.kind === "add" ? "加仓" : "平仓"}
            </span>
            <span className="w-24 shrink-0 text-slate-400">{px(p.price)}</span>
            <span className={p.kind === "add" ? "text-slate-500" : retTone(p.pnl_usdt)}>
              {p.kind === "add" ? "—" : usd(p.pnl_usdt)}
            </span>
          </div>
        ))}
      </div>
    </Card>
  );
}

export function ManualHoldPage() {
  const q = useManualHold();
  const qc = useQueryClient();
  const [dialog, setDialog] = useState<{
    kind: DialogKind;
    symbol: string;
    order?: FlatOrder;
  } | null>(null);
  const [busy, setBusy] = useState(false);
  const [flash, setFlash] = useState<{ tone: "ok" | "bad" | "warn"; text: string } | null>(null);
  const [extraInput, setExtraInput] = useState("");

  const items = q.data?.items ?? [];
  const positions = useMemo(
    () => items.filter((row) => row.status === "position"),
    [items],
  );
  const idles = useMemo(
    () => items.filter((row) => row.status === "idle"),
    [items],
  );
  const orders = useMemo(() => flattenOrders(items), [items]);
  const dialogRow = useMemo(
    () => items.find((row) => row.symbol === dialog?.symbol),
    [items, dialog],
  );

  if (q.isLoading) return <Loading />;
  if (q.error) return <ErrorBox message={String(q.error)} />;

  const d = q.data;
  if (!d) return <ErrorBox message="手动持仓接口无数据" />;

  const totals = d.totals;
  const stale = Boolean(d.stale);
  const confirm = {
    add: "ADD",
    reduce: "REDUCE",
    close: "CLOSE_ALL",
    stop: "STOP",
    stop_cancel: "STOP_CANCEL",
    order_cancel: "ORDER_CANCEL",
    order_reprice: "ORDER_REPRICE",
    trail: "TRAIL",
    add_margin: "ADD_MARGIN",
    limit_buy: "LIMIT_BUY",
    whitelist_add: "WHITELIST_ADD",
  };
  const stopPcts = d.actions?.stop_pcts ?? [0.02, 0.03, 0.05, 0.08, 0.1];
  const locked = busy || Boolean(d.dry_run);

  async function runAction(body: Record<string, unknown>) {
    setBusy(true);
    setFlash(null);
    try {
      const res = await api.manualHoldAction(body);
      let finalRes = res;
      if (res.status === "queued" || res.status === "running") {
        setFlash({ tone: "warn", text: res.message || "已入队，等待主进程。不要再点同一操作。" });
        if (res.id) {
          finalRes = await pollAction(res.id);
        }
      }
      if (finalRes.status === "queued" || finalRes.status === "running") {
        setFlash({
          tone: "warn",
          text: finalRes.message || "已入队。主进程还没接到命令前不要再点，否则会下两笔。",
        });
        setDialog(null);
      } else if (finalRes.ok) {
        setFlash(null);
        setDialog(null);
        await qc.invalidateQueries({ queryKey: ["manual-hold"] });
      } else {
        setFlash({ tone: "bad", text: finalRes.error || finalRes.message || "执行失败" });
      }
    } catch (err) {
      setFlash({ tone: "bad", text: String(err) });
    } finally {
      setBusy(false);
    }
  }

  async function addExtra(symbol?: string) {
    const raw = (symbol ?? extraInput).trim();
    if (!raw) return;
    setBusy(true);
    setFlash(null);
    try {
      const res = await api.manualHoldWhitelist({
        symbol: raw,
        confirm: confirm.whitelist_add || "WHITELIST_ADD",
      });
      if (res.ok) {
        setFlash(null);
        setExtraInput("");
        await qc.invalidateQueries({ queryKey: ["manual-hold"] });
      } else {
        setFlash({ tone: "bad", text: res.error || res.message || "加入失败" });
      }
    } catch (err) {
      setFlash({ tone: "bad", text: String(err) });
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="space-y-3">
      {d.error || stale ? (
        <ErrorBox
          message={
            d.error
            || `快照可能过期（来源 ${d.source ?? "—"}，年龄 ${d.age_sec ?? "?"}s）`
          }
        />
      ) : null}
      {flash && flash.tone !== "ok" ? (
        <div
          className={`rounded-lg border px-3 py-2 text-sm ${
            flash.tone === "warn"
              ? "border-status-warn/30 bg-status-warn/[0.07] text-status-warn"
              : "border-status-bad/30 bg-status-bad/[0.07] text-status-bad"
          }`}
        >
          {flash.text}
        </div>
      ) : null}

      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Metric dense label="白名单" value={totals.whitelist} />
        <Metric
          dense
          label="仓 / 挂单 / 空闲"
          value={`${totals.positions} / ${totals.orders_only} / ${totals.idle}`}
        />
        <Metric dense label="名义合计" value={num(totals.notional, 0)} />
        <Metric
          dense
          label="浮盈合计"
          value={usd(totals.pnl_usdt)}
          tone={retTone(totals.pnl_usdt)}
        />
      </div>

      <PnlCurve curve={d.pnl_curve} />

      <Card
        dense
        title="持仓"
        subtitle={
          <>
            BTC/SPCX ±1000U，山寨 ±100U。保证金只加逐仓；限价买不是市价加仓。开追踪：入场-6%起只上移；关掉再开从-6%重算；没有微峰
            {positions.length ? (
              <span className="text-slate-400">
                {" · "}止损 {stopSummary(positions)}
              </span>
            ) : null}
          </>
        }
      >
        {positions.length === 0 ? (
          <div className="py-4 text-center text-sm text-slate-500">当前没有手动仓</div>
        ) : (
          <HoldTable
            rows={positions}
            disabled={locked}
            onAdd={(sym) => setDialog({ kind: "add", symbol: sym })}
            onReduce={(sym) => setDialog({ kind: "reduce", symbol: sym })}
            onClose={(sym) => setDialog({ kind: "close", symbol: sym })}
            onStop={(sym) => setDialog({ kind: "stop", symbol: sym })}
            onStopCancel={(sym) => setDialog({ kind: "stop_cancel", symbol: sym })}
            onAddMargin={(sym) => setDialog({ kind: "add_margin", symbol: sym })}
            onLimitBuy={(sym) => setDialog({ kind: "limit_buy", symbol: sym })}
            onTrail={(sym) => setDialog({ kind: "trail", symbol: sym })}
          />
        )}
        {idles.length ? (
          <div className="mt-4 border-t border-surface-border pt-3">
            <div className="mb-2 text-[11px] text-slate-500">白名单空闲（开仓）。.env 常驻一直留；extra 没仓了会自动移出</div>
            <div className="flex flex-wrap gap-2">
              {idles.map((row, i) => (
                <div
                  key={row.symbol}
                  className="flex items-center gap-2 rounded-lg border border-surface-border px-2.5 py-1.5 text-xs text-slate-300"
                >
                  <span className="font-mono text-slate-500">{i + 1}</span>
                  <span className="font-medium">
                    <BinanceChartLink symbol={row.symbol} label={row.name} />
                  </span>
                  <ActBtn
                    disabled={locked || !row.in_whitelist}
                    onClick={() => setDialog({ kind: "add", symbol: row.symbol })}
                  >
                    开仓
                  </ActBtn>
                  <ActBtn
                    disabled={locked || !row.in_whitelist}
                    onClick={() => setDialog({ kind: "limit_buy", symbol: row.symbol })}
                  >
                    限价买
                  </ActBtn>
                </div>
              ))}
            </div>
          </div>
        ) : null}
      </Card>

      <Card
        dense
        title="委托"
        subtitle="改价=撤旧挂新，数量用剩余量"
      >
        {orders.length === 0 ? (
          <div className="py-4 text-center text-sm text-slate-500">当前无挂单</div>
        ) : (
          <OrderTable
            rows={orders}
            disabled={locked}
            onReprice={(order) => setDialog({ kind: "order_reprice", symbol: order.symbol, order })}
            onCancel={(order) => setDialog({ kind: "order_cancel", symbol: order.symbol, order })}
          />
        )}
      </Card>

      <Card dense title="名单" subtitle=".env 常驻不能网页改；extra 没仓就移出，R45 可以再接手">
        <div className="grid gap-4 sm:grid-cols-2 text-xs text-slate-400">
          <div>
            <div className="mb-1 text-[10px] text-slate-600">.env 常驻 MANUAL_HOLD_SYMBOLS</div>
            {d.env_symbols.length
              ? d.env_symbols.map((s, i) => (
                <span key={s}>
                  {i + 1}.<BinanceChartLink symbol={s} />
                  {i < d.env_symbols.length - 1 ? "、" : ""}
                </span>
              ))
              : "无"}
          </div>
          <div>
            <div className="mb-1 text-[10px] text-slate-600">extra · R45 开过的仓（10 名额，点 + 加入后可手动开仓；平仓后自动移出）</div>
            <div className="mb-2 flex flex-wrap gap-1.5">
              {Array.from({ length: d.r45_open_slots ?? 10 }, (_, i) => {
                const sym = (d.r45_opened_symbols ?? [])[i];
                if (!sym) {
                  return (
                    <span
                      key={`empty-${i}`}
                      className="inline-flex items-center gap-1 rounded border border-dashed border-surface-border px-2 py-1 font-mono text-[11px] text-slate-600"
                    >
                      {i + 1}.空
                    </span>
                  );
                }
                const name = sym.replace("/USDT:USDT", "");
                const inEnv = d.env_symbols.includes(sym);
                const inExtra = d.extra_symbols.includes(sym);
                return (
                  <span
                    key={sym}
                    className="inline-flex items-center gap-1 rounded border border-surface-border bg-black/20 px-2 py-1 font-mono text-[11px] text-slate-200"
                  >
                    {i + 1}.<BinanceChartLink symbol={sym} label={name} />
                    {inEnv ? (
                      <span className="text-[10px] text-slate-500">常驻</span>
                    ) : inExtra ? (
                      <span className="text-[10px] text-slate-500">已加入</span>
                    ) : (
                      <button
                        type="button"
                        disabled={busy}
                        onClick={() => void addExtra(name)}
                        className="flex h-4 w-4 items-center justify-center rounded bg-accent/20 text-accent hover:bg-accent/30 disabled:opacity-50"
                        title={`加入 extra：${name}`}
                      >
                        +
                      </button>
                    )}
                  </span>
                );
              })}
            </div>
            {d.extra_symbols.length ? (
              <div className="mb-2 text-[10px] text-slate-500">
                已在 extra：{d.extra_symbols.map((s, i) => (
                  <span key={s}>
                    {i > 0 ? "、" : ""}
                    <BinanceChartLink symbol={s} />
                  </span>
                ))}
              </div>
            ) : null}
            <div className="flex gap-2">
              <input
                value={extraInput}
                onChange={(e) => setExtraInput(e.target.value.toUpperCase())}
                onKeyDown={(e) => {
                  if (e.key === "Enter") {
                    e.preventDefault();
                    void addExtra();
                  }
                }}
                placeholder="ETH / DOGE"
                disabled={busy}
                className="w-28 rounded-lg border border-surface-border bg-black/30 px-2 py-1.5 font-mono text-slate-100"
              />
              <button
                type="button"
                disabled={busy || !extraInput.trim()}
                onClick={() => void addExtra()}
                className="rounded-lg border border-surface-border px-2.5 py-1.5 text-[11px] text-slate-200 hover:border-accent/40 hover:text-accent disabled:opacity-50"
              >
                {busy ? "提交中…" : "加入 extra"}
              </button>
            </div>
          </div>
        </div>
      </Card>

      <ActionDialog
        kind={dialog?.kind && isPositionDialog(dialog.kind) ? dialog.kind : null}
        row={dialogRow}
        busy={busy}
        addDefault={dialog?.symbol ? stepNotionalUsdt(dialog.symbol, d.actions) : 100}
        addMin={Number(d.actions?.add_notional_min ?? 10)}
        addMax={Number(d.actions?.add_notional_max ?? 50000)}
        marginDefault={Number(d.actions?.add_margin_usdt ?? 20)}
        marginMin={Number(d.actions?.add_margin_min ?? 1)}
        marginMax={Number(d.actions?.add_margin_max ?? 50000)}
        stopPcts={stopPcts}
        confirm={confirm}
        onClose={() => !busy && setDialog(null)}
        onSubmit={runAction}
      />
      <OrderActionDialog
        kind={dialog?.kind === "order_cancel" || dialog?.kind === "order_reprice" ? dialog.kind : null}
        order={dialog?.order}
        busy={busy}
        confirm={confirm}
        onClose={() => !busy && setDialog(null)}
        onSubmit={runAction}
      />
    </div>
  );
}

function HoldTable({
  rows,
  disabled,
  onAdd,
  onReduce,
  onClose,
  onStop,
  onStopCancel,
  onAddMargin,
  onLimitBuy,
  onTrail,
}: {
  rows: ManualHoldItem[];
  disabled: boolean;
  onAdd: (symbol: string) => void;
  onReduce: (symbol: string) => void;
  onClose: (symbol: string) => void;
  onStop: (symbol: string) => void;
  onStopCancel: (symbol: string) => void;
  onAddMargin: (symbol: string) => void;
  onLimitBuy: (symbol: string) => void;
  onTrail: (symbol: string) => void;
}) {
  const ordered = [...rows].sort((a, b) => a.name.localeCompare(b.name));
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[1180px] text-left text-sm">
        <thead className="text-xs text-slate-500">
          <tr className="border-b border-surface-border">
            <th className="pb-2 pr-3">编号</th>
            <th className="pb-2 pr-3">标的</th>
            <th className="pb-2 pr-3">来源</th>
            <th className="pb-2 pr-3">状态</th>
            <th className="pb-2 pr-3">方向</th>
            <th className="pb-2 pr-3">入场 / 现价</th>
            <th className="pb-2 pr-3">名义</th>
            <th className="pb-2 pr-3">浮盈</th>
            <th className="pb-2 pr-3">止损</th>
            <th className="pb-2 pr-3">止损剩余</th>
            <th className="pb-2 pr-3">强平</th>
            <th className="pb-2">操作</th>
          </tr>
        </thead>
        <tbody>
          {ordered.map((row, i) => {
            const stop = liveStopPrice(row);
            const remain = stopRemainRatio(row);
            return (
            <tr key={row.symbol} className="border-b border-surface-border/60 hover:bg-surface-border/20">
              <td className="py-2.5 pr-3 font-mono text-xs text-slate-500">{i + 1}</td>
              <td className="py-2.5 pr-3 font-medium text-slate-200">
                <BinanceChartLink symbol={row.symbol} label={row.name} />
                {!row.in_whitelist ? (
                  <span className="ml-1"><Badge tone="warn">已移出名单</Badge></span>
                ) : null}
              </td>
              <td className="py-2.5 pr-3 text-xs text-slate-500">{sourceLabel(row.source)}</td>
              <td className="py-2.5 pr-3">
                <Badge tone={statusTone(row.status)}>{statusLabel(row.status)}</Badge>
                {row.has_stop_order === false ? (
                  <span className="ml-1"><Badge tone="bad">无保护止损</Badge></span>
                ) : null}
                {row.has_stop_order == null ? (
                  <span className="ml-1"><Badge tone="warn">止损未知</Badge></span>
                ) : null}
                {row.user_managed ? (
                  <span className="ml-1"><Badge tone="warn">你在管止损</Badge></span>
                ) : row.trail_enabled ? (
                  <span className="ml-1"><Badge tone="ok">{row.trail_active ? (row.partial_close_done ? "追踪中·已半仓" : "追踪已开") : "追踪已开"}</Badge></span>
                ) : null}
              </td>
              <td className="py-2.5 pr-3 text-xs text-slate-400">{sideLabel(row.side)}</td>
              <td className="py-2.5 pr-3 font-mono text-xs text-slate-400">
                {`${px(row.entry)} → ${px(row.mark)}`}
              </td>
              <td className="py-2.5 pr-3 font-mono text-xs text-slate-400">
                {`${num(row.notional, 0)}U${row.leverage ? ` · ${num(row.leverage, 0)}x` : ""}`}
              </td>
              <td className={`py-2.5 pr-3 font-mono text-xs ${retTone(row.pnl_usdt)}`}>
                {`${usd(row.pnl_usdt)} · ${pct(row.pnl_pct, 1)}`}
              </td>
              <td className={`py-2.5 pr-3 font-mono text-xs ${stop == null ? "text-status-bad" : "text-slate-400"}`}>
                {px(stop)}
              </td>
              <td
                className={`py-2.5 pr-3 font-mono text-xs ${
                  remain == null
                    ? "text-slate-500"
                    : remain <= 0
                      ? "text-status-bad"
                      : remain < 0.01
                        ? "text-status-warn"
                        : "text-slate-400"
                }`}
              >
                {pct(remain, 1)}
              </td>
              <td className="py-2.5 pr-3 font-mono text-xs text-slate-400">
                {px(row.liquidation_price)}
                {row.margin_mode === "isolated" ? (
                  <div className="text-[10px] text-slate-500">
                    逐仓{row.isolated_wallet_usdt != null ? ` ${usd(row.isolated_wallet_usdt)}` : ""}
                  </div>
                ) : row.margin_mode === "cross" ? (
                  <div className="text-[10px] text-slate-500">全仓</div>
                ) : null}
              </td>
              <td className="py-2.5">
                <div className="flex flex-wrap gap-1">
                  <ActBtn disabled={disabled || !row.in_whitelist} onClick={() => onAdd(row.symbol)}>加仓</ActBtn>
                  {row.side === "long" ? (
                    <ActBtn disabled={disabled || !row.in_whitelist} onClick={() => onLimitBuy(row.symbol)}>限价买</ActBtn>
                  ) : null}
                  {row.side === "long" ? (
                    <ActBtn
                      disabled={disabled || !row.in_whitelist || row.margin_mode === "cross"}
                      title={row.margin_mode === "cross" ? "全仓不能加保证金" : "向逐仓钱包划入 USDT"}
                      onClick={() => onAddMargin(row.symbol)}
                    >
                      保证金
                    </ActBtn>
                  ) : null}
                  {row.side === "long" ? (
                    <ActBtn disabled={disabled || !row.in_whitelist} onClick={() => onReduce(row.symbol)}>减仓</ActBtn>
                  ) : null}
                  {row.side === "long" ? (
                    <ActBtn disabled={disabled || !row.in_whitelist} danger onClick={() => onClose(row.symbol)}>全平</ActBtn>
                  ) : null}
                  {row.side === "long" ? (
                    <ActBtn disabled={disabled || !row.in_whitelist} onClick={() => onStop(row.symbol)}>止损</ActBtn>
                  ) : null}
                  {row.side === "long" ? (
                    <ActBtn disabled={disabled || !row.in_whitelist} danger onClick={() => onStopCancel(row.symbol)}>撤止损</ActBtn>
                  ) : null}
                  {row.side === "long" ? (
                    <ActBtn disabled={disabled || !row.in_whitelist} onClick={() => onTrail(row.symbol)}>
                      {row.trail_enabled ? "关追踪" : "开追踪"}
                    </ActBtn>
                  ) : null}
                </div>
              </td>
            </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function OrderTable({
  rows,
  disabled,
  onReprice,
  onCancel,
}: {
  rows: FlatOrder[];
  disabled: boolean;
  onReprice: (order: FlatOrder) => void;
  onCancel: (order: FlatOrder) => void;
}) {
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[920px] text-left text-sm">
        <thead className="text-xs text-slate-500">
          <tr className="border-b border-surface-border">
            <th className="pb-2 pr-3">编号</th>
            <th className="pb-2 pr-3">标的</th>
            <th className="pb-2 pr-3">类型</th>
            <th className="pb-2 pr-3">方向</th>
            <th className="pb-2 pr-3">触发 / 限价</th>
            <th className="pb-2 pr-3">数量</th>
            <th className="pb-2 pr-3">单号</th>
            <th className="pb-2">操作</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((order, i) => {
            const price = orderPrice(order);
            return (
              <tr key={`${order.symbol}-${order.id || i}`} className="border-b border-surface-border/60">
                <td className="py-2.5 pr-3 font-mono text-xs text-slate-500">{i + 1}</td>
                <td className="py-2.5 pr-3 font-medium text-slate-200">
                  <BinanceChartLink symbol={order.symbol} label={order.name} />
                </td>
                <td className="py-2.5 pr-3 text-xs text-slate-400">{orderKindLabel(order)}</td>
                <td className="py-2.5 pr-3">{orderSide(order.side)}</td>
                <td className="py-2.5 pr-3 font-mono text-xs text-slate-200">
                  {px(price)}
                </td>
                <td className="py-2.5 pr-3 font-mono text-xs text-slate-300">
                  {order.amount == null ? "—" : num(order.amount, 6)}
                </td>
                <td className="py-2.5 pr-3 font-mono text-[11px] text-slate-500">{order.id || "—"}</td>
                <td className="py-2.5">
                  <div className="flex flex-wrap gap-1">
                    <ActBtn
                      disabled={disabled || !order.in_whitelist || !order.id || price == null}
                      onClick={() => onReprice(order)}
                    >
                      改价
                    </ActBtn>
                    <ActBtn
                      disabled={disabled || !order.in_whitelist || !order.id}
                      danger
                      onClick={() => onCancel(order)}
                    >
                      撤销
                    </ActBtn>
                  </div>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function ActBtn({
  children,
  onClick,
  disabled,
  danger,
  title,
}: {
  children: string;
  onClick: () => void;
  disabled?: boolean;
  danger?: boolean;
  title?: string;
}) {
  return (
    <button
      type="button"
      disabled={disabled}
      title={title}
      onClick={onClick}
      className={`rounded border px-2 py-0.5 text-[11px] ${
        disabled
          ? "cursor-not-allowed border-surface-border text-slate-600"
          : danger
            ? "border-status-bad/40 text-status-bad hover:bg-status-bad/10"
            : "border-surface-border text-slate-300 hover:border-accent/40 hover:text-accent"
      }`}
    >
      {children}
    </button>
  );
}

function OrderActionDialog({
  kind,
  order,
  busy,
  confirm,
  onClose,
  onSubmit,
}: {
  kind: "order_cancel" | "order_reprice" | null;
  order?: FlatOrder;
  busy: boolean;
  confirm: Record<string, string>;
  onClose: () => void;
  onSubmit: (body: Record<string, unknown>) => Promise<void>;
}) {
  const current = order ? orderPrice(order) : null;
  const [newPrice, setNewPrice] = useState(current != null ? String(current) : "");

  useEffect(() => {
    setNewPrice(current != null ? String(current) : "");
  }, [kind, order?.id, current]);

  if (!kind || !order) return null;
  const next = Number(newPrice);
  const priceOk = Number.isFinite(next) && next > 0 && (current == null || next !== current);

  return (
    <Modal
      open
      title={`${order.name} · ${kind === "order_reprice" ? "改价" : "撤销委托"}`}
      subtitle="由主进程向交易所改单。改价=撤旧单再挂新价，数量沿用剩余量。"
      onClose={onClose}
    >
      <div className="space-y-3 text-sm text-slate-300">
        <p>
          {orderKindLabel(order)} {orderSide(order.side)}
          {current != null ? ` @ ${px(current)}` : ""}
          {order.amount != null ? ` × ${num(order.amount, 6)}` : ""}
        </p>
        {kind === "order_reprice" ? (
          <>
            <label className="block text-xs text-slate-500">
              新价格
              <input
                value={newPrice}
                onChange={(e) => setNewPrice(e.target.value)}
                className="mt-1 w-full rounded-lg border border-surface-border bg-black/30 px-3 py-2 font-mono text-slate-100"
              />
            </label>
            <button
              type="button"
              disabled={busy || !priceOk}
              onClick={() => onSubmit({
                action: "order_reprice",
                symbol: order.symbol,
                confirm: confirm.order_reprice,
                order_id: order.id,
                kind: order.kind === "algo" ? "algo" : "plain",
                new_price: next,
              })}
              className="rounded-lg bg-accent/20 px-4 py-2 text-sm text-accent hover:bg-accent/30 disabled:opacity-50"
            >
              {busy ? "提交中…" : "确认改价"}
            </button>
          </>
        ) : (
          <button
            type="button"
            disabled={busy}
            onClick={() => onSubmit({
              action: "order_cancel",
              symbol: order.symbol,
              confirm: confirm.order_cancel,
              order_id: order.id,
              kind: order.kind === "algo" ? "algo" : "plain",
            })}
            className="rounded-lg border border-status-bad/40 px-4 py-2 text-sm text-status-bad hover:bg-status-bad/10 disabled:opacity-50"
          >
            {busy ? "提交中…" : "确认撤销这张单"}
          </button>
        )}
      </div>
    </Modal>
  );
}

function dialogTitle(kind: Exclude<DialogKind, "order_cancel" | "order_reprice">, row: ManualHoldItem): string {
  if (kind === "close") return "全平";
  if (kind === "stop") return "挂止损";
  if (kind === "stop_cancel") return "撤止损";
  if (kind === "trail") return row.trail_enabled ? "关追踪" : "开追踪";
  if (kind === "add_margin") return "加保证金";
  if (kind === "limit_buy") return "挂限价买";
  if (kind === "reduce") return "减仓";
  return row.status === "idle" ? "开仓" : "加仓";
}

function ActionDialog({
  kind,
  row,
  busy,
  addDefault,
  addMin,
  addMax,
  marginDefault,
  marginMin,
  marginMax,
  stopPcts,
  confirm,
  onClose,
  onSubmit,
}: {
  kind: Exclude<DialogKind, "order_cancel" | "order_reprice"> | null;
  row?: ManualHoldItem;
  busy: boolean;
  addDefault: number;
  addMin: number;
  addMax: number;
  marginDefault: number;
  marginMin: number;
  marginMax: number;
  stopPcts: number[];
  confirm: Record<string, string>;
  onClose: () => void;
  onSubmit: (body: Record<string, unknown>) => Promise<void>;
}) {
  const [notional, setNotional] = useState(String(addDefault));
  const [closeName, setCloseName] = useState("");
  const [customStop, setCustomStop] = useState("");
  const [marginAmt, setMarginAmt] = useState(String(marginDefault));
  const [limitPrice, setLimitPrice] = useState("");

  useEffect(() => {
    setNotional(String(addDefault));
    setCloseName("");
    setCustomStop("");
    setMarginAmt(String(marginDefault));
    setLimitPrice(row?.mark != null && row.mark > 0 ? String(row.mark) : "");
  }, [kind, row?.symbol, addDefault, marginDefault, row?.mark]);

  if (!kind || !row) return null;
  const mark = row.mark ?? 0;
  const addAmt = Number(notional);
  const addOk = Number.isFinite(addAmt) && addAmt >= addMin && addAmt <= addMax;
  const canSetStop = row.status === "position" && row.side === "long";
  const marginVal = Number(marginAmt);
  const marginOk = Number.isFinite(marginVal) && marginVal >= marginMin && marginVal <= marginMax;
  const limitPx = Number(limitPrice);
  const limitOk = Number.isFinite(limitPx) && limitPx > 0 && addOk;
  const limitAboveMark = mark > 0 && limitPx >= mark;

  return (
    <Modal
      open
      title={`${row.name} · ${dialogTitle(kind, row)}`}
      subtitle="由主进程执行。追踪不含微峰止盈。"
      onClose={onClose}
    >
      {kind === "add" || kind === "reduce" ? (
        <div className="space-y-3 text-sm text-slate-300">
          <p>
            {kind === "reduce"
              ? "reduce-only 市价卖出固定名义。剩余不足则全平并撤止损。BTC/SPCX 默认 1000U，山寨 100U。"
              : "市价买入，名义价值可改。空闲名单等于开新仓；已有仓就是加仓。BTC 按 100x、SPCX 按 75x 尝试设杠杆。BTC/SPCX 默认 1000U，山寨 100U。"}
          </p>
          <label className="block text-xs text-slate-500">
            名义 USDT
            <input
              type="number"
              min={addMin}
              max={addMax}
              step="10"
              value={notional}
              onChange={(e) => setNotional(e.target.value)}
              className="mt-1 w-full rounded-lg border border-surface-border bg-black/30 px-3 py-2 font-mono text-slate-100"
            />
          </label>
          <button
            type="button"
            disabled={busy || !addOk}
            onClick={() => onSubmit({
              action: kind,
              symbol: row.symbol,
              confirm: kind === "reduce" ? confirm.reduce : confirm.add,
              notional_usdt: addAmt,
            })}
            className={`rounded-lg px-4 py-2 text-sm disabled:opacity-50 ${
              kind === "reduce"
                ? "border border-status-bad/40 text-status-bad hover:bg-status-bad/10"
                : "bg-accent/20 text-accent hover:bg-accent/30"
            }`}
          >
            {busy ? "提交中…" : `确认${kind === "reduce" ? "减仓" : "市价买入"} ${addOk ? notional : "?"}U`}
          </button>
        </div>
      ) : null}

      {kind === "limit_buy" ? (
        <div className="space-y-3 text-sm text-slate-300">
          <p>
            挂 GTC 限价买单，不是市价加仓。成交后才会加仓。现价 {mark > 0 ? px(mark) : "—"}。
            限价高于现价会立刻吃单。高于现价 20% 会被拒绝。
          </p>
          <label className="block text-xs text-slate-500">
            名义 USDT
            <input
              type="number"
              min={addMin}
              max={addMax}
              step="10"
              value={notional}
              onChange={(e) => setNotional(e.target.value)}
              className="mt-1 w-full rounded-lg border border-surface-border bg-black/30 px-3 py-2 font-mono text-slate-100"
            />
          </label>
          <label className="block text-xs text-slate-500">
            限价
            <input
              type="number"
              min={0}
              step="any"
              value={limitPrice}
              onChange={(e) => setLimitPrice(e.target.value)}
              className="mt-1 w-full rounded-lg border border-surface-border bg-black/30 px-3 py-2 font-mono text-slate-100"
            />
          </label>
          {limitAboveMark ? (
            <p className="text-xs text-status-warn">限价 ≥ 现价，提交后可能立刻成交。</p>
          ) : null}
          <button
            type="button"
            disabled={busy || !limitOk}
            onClick={() => onSubmit({
              action: "limit_buy",
              symbol: row.symbol,
              confirm: confirm.limit_buy,
              notional_usdt: addAmt,
              limit_price: limitPx,
            })}
            className="rounded-lg bg-accent/20 px-4 py-2 text-sm text-accent hover:bg-accent/30 disabled:opacity-50"
          >
            {busy ? "提交中…" : `确认限价买 ${addOk ? notional : "?"}U @ ${limitOk ? limitPrice : "?"}`}
          </button>
        </div>
      ) : null}

      {kind === "add_margin" ? (
        <div className="space-y-3 text-sm text-slate-300">
          <p>
            向逐仓钱包划入 USDT，仓位数量不变，强平价会下移。这不是加仓。
            {row.margin_mode === "cross" ? " 当前是全仓，不能加。" : ""}
            {row.margin_mode === "isolated" && row.isolated_wallet_usdt != null
              ? ` 当前逐仓钱包 ${usd(row.isolated_wallet_usdt)}。`
              : ""}
          </p>
          <label className="block text-xs text-slate-500">
            保证金 USDT
            <input
              type="number"
              min={marginMin}
              max={marginMax}
              step="1"
              value={marginAmt}
              onChange={(e) => setMarginAmt(e.target.value)}
              className="mt-1 w-full rounded-lg border border-surface-border bg-black/30 px-3 py-2 font-mono text-slate-100"
            />
          </label>
          <button
            type="button"
            disabled={busy || !marginOk || row.margin_mode === "cross"}
            onClick={() => onSubmit({
              action: "add_margin",
              symbol: row.symbol,
              confirm: confirm.add_margin,
              margin_usdt: marginVal,
            })}
            className="rounded-lg bg-accent/20 px-4 py-2 text-sm text-accent hover:bg-accent/30 disabled:opacity-50"
          >
            {busy ? "提交中…" : `确认加保证金 ${marginOk ? marginAmt : "?"}U`}
          </button>
        </div>
      ) : null}

      {kind === "stop_cancel" ? (
        <div className="space-y-3 text-sm text-slate-300">
          <p>撤销该币全部条件单 / 止损。已挂限价单不会动。</p>
          {row.trail_enabled ? (
            <p className="text-xs text-status-warn">
              追踪还开着。撤止损后会同时关掉追踪，否则下一拍会再挂上。
            </p>
          ) : null}
          <button
            type="button"
            disabled={busy}
            onClick={() => onSubmit({
              action: "stop_cancel",
              symbol: row.symbol,
              confirm: confirm.stop_cancel,
            })}
            className="rounded-lg border border-status-bad/40 px-4 py-2 text-sm text-status-bad hover:bg-status-bad/10 disabled:opacity-50"
          >
            {busy ? "提交中…" : row.trail_enabled ? "确认关追踪并撤止损" : "确认撤止损"}
          </button>
        </div>
      ) : null}

      {kind === "close" ? (
        <div className="space-y-3 text-sm text-slate-300">
          <p>reduce-only 市价卖掉全部多头，并撤掉该币止损单。请输入简称 <span className="font-mono text-status-bad">{row.name}</span> 再确认。</p>
          <input
            value={closeName}
            onChange={(e) => setCloseName(e.target.value)}
            placeholder={row.name}
            className="w-full rounded-lg border border-surface-border bg-black/30 px-3 py-2 font-mono text-slate-100"
          />
          <button
            type="button"
            disabled={busy || closeName.trim().toUpperCase() !== row.name.toUpperCase()}
            onClick={() => onSubmit({
              action: "close",
              symbol: row.symbol,
              confirm: confirm.close,
              confirm_name: closeName.trim().toUpperCase(),
            })}
            className="rounded-lg border border-status-bad/40 px-4 py-2 text-sm text-status-bad hover:bg-status-bad/10 disabled:opacity-50"
          >
            {busy ? "提交中…" : "确认全平"}
          </button>
        </div>
      ) : null}

      {kind === "stop" ? (
        <div className="space-y-3 text-sm text-slate-300">
          {canSetStop ? (
            <>
              <p>交易所原生 STOP，触发后 reduce-only 市价平仓。现价 {mark > 0 ? px(mark) : "—"}。</p>
              <div className="flex flex-wrap gap-2">
                {stopPcts.map((p) => {
                  const trig = mark > 0 ? mark * (1 - p) : 0;
                  return (
                    <button
                      key={p}
                      type="button"
                      disabled={busy || mark <= 0}
                      onClick={() => onSubmit({
                        action: "stop",
                        symbol: row.symbol,
                        confirm: confirm.stop,
                        stop_pct: p,
                      })}
                      className="rounded border border-surface-border px-2.5 py-1 text-xs text-slate-200 hover:border-accent/40 disabled:opacity-50"
                    >
                      -{(p * 100).toFixed(0)}%{trig > 0 ? ` @${px(trig)}` : ""}
                    </button>
                  );
                })}
              </div>
              <div className="flex gap-2">
                <input
                  value={customStop}
                  onChange={(e) => setCustomStop(e.target.value)}
                  placeholder="自定义止损价"
                  className="flex-1 rounded-lg border border-surface-border bg-black/30 px-3 py-2 font-mono text-slate-100"
                />
                <button
                  type="button"
                  disabled={busy || !Number(customStop)}
                  onClick={() => onSubmit({
                    action: "stop",
                    symbol: row.symbol,
                    confirm: confirm.stop,
                    stop_price: Number(customStop),
                  })}
                  className="rounded-lg border border-surface-border px-3 py-2 text-xs text-slate-200 disabled:opacity-50"
                >
                  按价格挂
                </button>
              </div>
            </>
          ) : (
            <p>当前没有多头仓，不能新挂止损。要撤残留条件单，请用持仓行上的「撤止损」。</p>
          )}
        </div>
      ) : null}
      {kind === "trail" ? (
        <div className="space-y-3 text-sm text-slate-300">
          {row.trail_enabled ? (
            <p>关闭后 bot 不再自动改止损、也不平半仓。交易所上已挂的止损会留着。</p>
          ) : (
            <p>
              开启后：从入场价下方 6% 挂保护并只上移。关掉再开会从 -6% 重新算（已挂止损会按新价重挂）。
              加仓后止损按总仓一笔挂，不拆单。峰值 +12% 且回撤 5% 平半仓。没有微峰。你把止损往下调，bot 就停手。
            </p>
          )}
          <button
            type="button"
            disabled={busy || row.side !== "long"}
            onClick={() => onSubmit({
              action: "trail",
              symbol: row.symbol,
              confirm: confirm.trail,
              enabled: !row.trail_enabled,
            })}
            className="w-full rounded-lg bg-accent px-3 py-2 text-sm text-white disabled:opacity-50"
          >
            {busy ? "提交中…" : row.trail_enabled ? "确认关闭追踪" : "确认开启追踪"}
          </button>
        </div>
      ) : null}
    </Modal>
  );
}
