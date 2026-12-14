import { breadthChip, breadthChipTone, type BreadthView } from "./BreadthLadderCard";
import { useCockpit } from "../hooks/queries";
import { confirmationHealth } from "../lib/confirmationHealth";

export function RuntimeHealthBar() {
  const q = useCockpit();
  const snap = q.data?.snapshot as Record<string, unknown> | undefined;
  const runtime = q.data?.server_runtime;
  const stale = q.data?.stale ?? true;
  const confirmation = confirmationHealth(snap?.confirmation_filter);
  const ok = Boolean(q.data?.ok) && !stale && Boolean(q.data?.healthy) && !confirmation?.attention;
  const age = q.data?.age_sec;
  const dry = Boolean(snap?.paper_trading_enabled ?? snap?.dry_run);
  const manualHold = (snap?.manual_hold ?? {}) as {
    totals?: { positions?: number; orders_only?: number; whitelist?: number; no_stop?: number };
  };
  const paused = Boolean(snap?.paused);
  const sl = (snap?.sl_coverage ?? {}) as { ok?: number; total?: number };
  const regime = (snap?.regime ?? {}) as { label?: string };
  const breadth = (snap?.breadth ?? null) as BreadthView | null;
  const tradingReady = Boolean(snap?.trading_ready ?? snap?.startup_ready);
  const host = runtime?.host;
  const writer = runtime?.writer;
  const queues = runtime?.queues;

  let status = "异常";
  let tone = "bg-status-bad text-status-bad";
  if (q.isLoading) {
    status = "加载中";
    tone = "bg-slate-500 text-slate-400";
  } else if (!q.data?.ok || q.data?.error) {
    status = "快照失败";
    tone = "bg-status-bad text-status-bad";
  } else if (stale) {
    status = "心跳过期";
    tone = "bg-status-warn text-status-warn";
  } else if (paused) {
    status = "已暂停";
    tone = "bg-status-warn text-status-warn";
  } else if (ok) {
    status = "运行正常";
    tone = "bg-status-ok text-status-ok";
  } else {
    status = "需关注";
    tone = "bg-status-warn text-status-warn";
  }

  const serverTone =
    runtime?.severity === "ok"
      ? "bg-status-ok/15 text-status-ok"
      : runtime?.severity === "warn"
        ? "bg-status-warn/15 text-status-warn"
        : runtime?.severity === "bad"
          ? "bg-status-bad/15 text-status-bad"
          : "bg-surface-border/50 text-slate-400";

  const loadPct = host?.load1_pct;
  const hostTitle = [
    host?.load1 != null
      ? `1/5/15分钟排队 ${host.load1}/${host.load5 ?? "—"}/${host.load15 ?? "—"}`
        + (host.cpu_count ? ` · ${host.cpu_count}核` : "")
        + (loadPct != null ? ` · 约${loadPct}%` : "")
      : null,
    host?.mem_avail_gb != null ? `可用内存 ${host.mem_avail_gb}G/${host.mem_total_gb ?? "—"}G` : null,
    host?.disk_free_gb != null ? `磁盘剩余 ${host.disk_free_gb}G（已用 ${host.disk_used_pct ?? "—"}%）` : null,
    runtime?.main?.pid != null ? `主进程 PID ${runtime.main.pid}` : null,
    tradingReady ? "trading_ready" : `未就绪 ${runtime?.main?.readiness_reason || ""}`.trim(),
  ].filter(Boolean).join(" · ");

  const hostLabel = [
    runtime?.label ?? "服务器",
    loadPct != null ? `负载${loadPct}%` : (host?.load1 != null ? `负载${host.load1.toFixed(1)}` : null),
    host?.disk_used_pct != null ? `盘${host.disk_used_pct.toFixed(0)}%` : null,
  ].filter(Boolean).join(" ");

  const writerOk = writer?.ok !== false;
  const queueBacklog = Number(queues?.backlog ?? 0);

  return (
    <div className="flex items-center gap-1.5 whitespace-nowrap text-[10px]">
      <span className={`inline-flex items-center gap-1.5 rounded-md px-2 py-1 ${tone}/15`}>
        <span className={`h-1.5 w-1.5 rounded-full ${tone.split(" ")[0]}`} />
        {status}
      </span>
      <span className={`rounded-md px-2 py-1 ${serverTone}`} title={hostTitle || undefined}>
        {hostLabel}
      </span>
      <span
        className={`rounded-md px-2 py-1 ${
          tradingReady ? "bg-status-ok/15 text-status-ok" : "bg-status-warn/15 text-status-warn"
        }`}
        title={runtime?.main?.readiness_reason || undefined}
      >
        {tradingReady ? "交易就绪" : "交易未就绪"}
        {runtime?.main?.pid != null ? ` · pid ${runtime.main.pid}` : ""}
      </span>
      <span
        className={`rounded-md px-2 py-1 ${
          writerOk ? "bg-surface-border/50 text-slate-400" : "bg-status-warn/15 text-status-warn"
        }`}
        title={
          writer
            ? `研究写库 队列${writer.queue_depth ?? "—"} · 丢弃${writer.dropped ?? 0} · 失败${writer.write_failures ?? 0}`
            : undefined
        }
      >
        {writerOk ? "写库正常" : "写库告警"}
      </span>
      <span
        className={`rounded-md px-2 py-1 ${
          queueBacklog > 0 ? "bg-status-warn/15 text-status-warn" : "bg-surface-border/50 text-slate-400"
        }`}
        title={`信号队列 ${queues?.r45_signals ?? 0} · 后台 ${queues?.background_tasks ?? 0}`}
      >
        队列 {queueBacklog}
      </span>
      <span className="rounded-md bg-surface-border/50 px-2 py-1 text-slate-400">
        {dry ? "模拟" : "实盘"}
      </span>
      {confirmation && (
        <span
          className={`rounded-md px-2 py-1 ${
            confirmation.tone === "bad" ? "bg-status-bad/15 text-status-bad"
              : confirmation.tone === "warn" ? "bg-status-warn/15 text-status-warn"
              : confirmation.tone === "ok" ? "bg-status-ok/15 text-status-ok"
              : "bg-surface-border/50 text-slate-400"
          }`}
          title={confirmation.detail}
        >
          {confirmation.label}
        </span>
      )}
      <span
        className={`rounded-md px-2 py-1 ${
          Number(manualHold.totals?.no_stop ?? 0) > 0
            ? "bg-status-bad/15 text-status-bad"
            : Number(manualHold.totals?.positions ?? 0) > 0
              ? "bg-accent/15 text-accent"
              : "bg-surface-border/50 text-slate-400"
        }`}
        title="手动白名单仓；R45 不托管"
      >
        手动仓 {Number(manualHold.totals?.positions ?? 0)}
        {Number(manualHold.totals?.orders_only ?? 0) > 0
          ? ` · 挂单${Number(manualHold.totals?.orders_only ?? 0)}`
          : ""}
      </span>
      <span className="rounded-md bg-surface-border/50 px-2 py-1 text-slate-400">
        {paused ? "暂停开仓" : "交易运行"}
      </span>
      <span className="rounded-md bg-surface-border/50 px-2 py-1 text-slate-400">
        心跳 {age == null ? "—" : `${age.toFixed(0)}s`}
      </span>
      <span className="rounded-md bg-surface-border/50 px-2 py-1 text-slate-400">
        BTC 只观察
      </span>
      <span className="rounded-md bg-surface-border/50 px-2 py-1 text-slate-400">
        止损 {sl.ok ?? 0}/{sl.total ?? 0}
      </span>
      <span
        className={`rounded-md px-2 py-1 ${breadthChipTone(breadth)}`}
        title="全市场 24h 收跌占比。武装后同一只币要再低一档才放行"
      >
        {breadthChip(breadth)}
      </span>
      <span className="rounded-md bg-surface-border/50 px-2 py-1 text-slate-400">
        {regime.label ?? "大盘?"}
      </span>
    </div>
  );
}
