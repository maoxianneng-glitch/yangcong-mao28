import { useState } from "react";
import { PaperMicroExpandable } from "../components/PaperMicroSnapshot";
import { Card, Disclosure, ErrorBox, Loading, PageTabs, StatCell } from "../components/ui";
import { useLiveMicroAlbum } from "../hooks/queries";
import { frameReasonLabel, pct, px, retTone, time, usd } from "../lib/format";
import type { PaperShadowSnapshot } from "../types";

type AlbumView = "closed" | "tracking" | "rejected" | "open-only";

function RecordLabel({ symbol, ts, price }: { symbol: string; ts?: number | null; price?: number | null }) {
  return (
    <>
      <strong className="text-slate-200">{symbol.replace("/USDT:USDT", "")}</strong>
      <span className="text-slate-500">{time(ts)}</span>
      {price != null ? <span className="font-mono text-slate-300">{px(price)}</span> : null}
    </>
  );
}

function AlbumRecords({ album }: { album: Partial<PaperShadowSnapshot> }) {
  const [view, setView] = useState<AlbumView>("closed");
  const closed = album.recent_closes ?? [];
  const tracking = album.positions ?? [];
  const rejected = album.recent_reject_outcomes ?? [];
  const represented = new Set([...closed, ...tracking].map((row) => row.candidate_id).filter(Boolean));
  const openOnly = (album.recent_opens ?? []).filter((row) => !row.candidate_id || !represented.has(row.candidate_id));
  const tabs = [
    { id: "closed", label: "已平仓", hint: String(closed.length) },
    { id: "tracking", label: "跟拍中", hint: String(tracking.length) },
    { id: "rejected", label: "拒绝对照", hint: String(rejected.length) },
    { id: "open-only", label: "仅有开仓记录", hint: String(openOnly.length) },
  ] satisfies { id: AlbumView; label: string; hint: string }[];
  const count = { closed: closed.length, tracking: tracking.length, rejected: rejected.length, "open-only": openOnly.length }[view];

  return (
    <Card dense>
      <PageTabs dense active={view} onChange={setView} tabs={tabs} />
      {count === 0 ? <p className="py-8 text-center text-xs text-slate-400">暂无这类微观记录</p> : null}
      {view === "closed" ? closed.map((row) => (
        <PaperMicroExpandable key={`close-${row.candidate_id || row.symbol}-${row.closed_at}`} symbol={row.symbol}
          snap={row.micro_snapshot} followups={row.micro_followups} exitSnap={row.micro_exit_snapshot}
          header={<span className="flex flex-wrap items-baseline gap-x-3 gap-y-1 text-xs">
            <RecordLabel symbol={row.symbol} ts={row.closed_at} price={row.exit_price} />
            <span className={retTone(row.net_pnl_usdt)}>净盈亏 {usd(row.net_pnl_usdt)}</span>
            {row.reason ? <span className="text-slate-400">{frameReasonLabel(row.reason)}</span> : null}
          </span>}
        />
      )) : null}
      {view === "tracking" ? tracking.map((row) => (
        <PaperMicroExpandable key={`track-${row.candidate_id || row.symbol}`} symbol={row.symbol}
          snap={row.micro_snapshot} followups={row.micro_followups}
          header={<span className="flex flex-wrap items-baseline gap-x-3 gap-y-1 text-xs">
            <RecordLabel symbol={row.symbol} ts={row.opened_at} price={row.entry_price} />
            <span className={retTone(row.pnl_pct)}>浮动 {pct(row.pnl_pct, 1)}</span>
          </span>}
        />
      )) : null}
      {view === "rejected" ? rejected.map((row) => (
        <PaperMicroExpandable key={`reject-${row.candidate_id || row.symbol}-${row.completed_at}`} symbol={row.symbol}
          snap={row.reject_snapshot} followups={row.outcome_snapshot ? { "60": row.outcome_snapshot } : undefined}
          header={<span className="flex flex-wrap items-baseline gap-x-3 gap-y-1 text-xs">
            <RecordLabel symbol={row.symbol} ts={row.rejected_at} />
            <span className="text-slate-400">{row.reject_reason ? frameReasonLabel(row.reject_reason) : "已拒绝"}</span>
            <span className={retTone(row.return_60s_ratio)}>60 秒走势 {pct(row.return_60s_ratio, 2)}</span>
          </span>}
        />
      )) : null}
      {view === "open-only" ? openOnly.map((row) => (
        <PaperMicroExpandable key={`open-${row.candidate_id || row.symbol}-${row.opened_at}`} symbol={row.symbol}
          snap={row.micro_snapshot}
          header={<span className="flex flex-wrap items-baseline gap-x-3 gap-y-1 text-xs">
            <RecordLabel symbol={row.symbol} ts={row.opened_at} price={row.entry_price} />
          </span>}
        />
      )) : null}
    </Card>
  );
}

export function MicroPage() {
  const query = useLiveMicroAlbum();
  if (query.isPending) return <Loading />;
  if (query.error || !query.data?.ok) {
    return <ErrorBox message={query.data?.error || String(query.error || "微观记录不可用")} />;
  }
  const snapshot = query.data.snapshot as Record<string, unknown> | undefined;
  const album = (snapshot?.live_micro ?? {}) as Partial<PaperShadowSnapshot> & { snapshot_error?: string };
  const health = album.health;
  const failures = (health?.write_errors ?? 0) + (health?.research_writer_write_failures ?? 0);
  const dropped = health?.research_writer_dropped ?? 0;
  const fetchingAlbum = album.snapshot_error === "album_requested_waiting_for_main";
  return (
    <div className="space-y-3">
      <div>
        <h1 className="text-lg font-semibold text-slate-100">真钱微观</h1>
        <p className="mt-1 text-xs text-slate-400">查看开仓、跟拍、出场和拒绝当时的行情证据。</p>
      </div>
      {query.data.stale ? <ErrorBox message="主进程快照已过期，以下记录可能不是最新。" /> : null}
      {album.snapshot_error && !fetchingAlbum ? <ErrorBox message={`微观相册读取异常：${album.snapshot_error}`} /> : null}
      {failures || dropped ? <ErrorBox message={`采集写入失败 ${failures} 条，队列丢弃 ${dropped} 条。`} /> : null}
      {fetchingAlbum ? (
        <Card dense><p className="py-4 text-center text-xs text-slate-400">微观记录正在生成，页面会自动刷新。</p></Card>
      ) : <AlbumRecords album={album} />}
      {health ? (
        <Disclosure title="采集覆盖与版本">
          <div className="grid grid-cols-2 gap-2 md:grid-cols-4">
            <StatCell label="事件" value={health.event_count ?? "—"} />
            <StatCell label="实采秒数" value={health.bar_1s_connected_count ?? "—"} />
            <StatCell label="未观测秒数" value={health.bar_1s_unobserved_count ?? "—"} />
            <StatCell label="断流秒数" value={health.bar_1s_disconnected_count ?? "—"} />
          </div>
          <p className="mt-2 text-xs text-slate-500">{health.album_version || health.collection_contract_version || "采集版本未知"}</p>
        </Disclosure>
      ) : null}
    </div>
  );
}
