import { useState } from "react";
import { BinanceChartLink } from "../components/BinanceChartLink";
import { SortTh } from "../components/SortTh";
import { Badge, Card, ErrorBox, Loading, Metric, PageTabs } from "../components/ui";
import { useTableSort } from "../hooks/useTableSort";
import { useHlReport } from "../hooks/queries";
import type { HlAction, HlAlignment, HlBook, HlCoin, HlHolder, HlPosition, HlReport, HlRow, HlWhalePosition } from "../types";

type ScoreFilter = "all" | "picked";

function signedTone(text: string | number | null | undefined): string {
  if (typeof text === "number") {
    if (!Number.isFinite(text) || text === 0) return "text-slate-400";
    return text < 0 ? "text-status-bad" : "text-status-ok";
  }
  const value = String(text ?? "");
  if (!value || value === "—" || value === "样本不全") return "text-slate-400";
  if (value.startsWith("-")) return "text-status-bad";
  if (value === "0" || value.startsWith("0 ")) return "text-slate-300";
  return "text-status-ok";
}

function verdictTone(text: string): "ok" | "warn" | "bad" | "muted" {
  if (text === "入选" || text.startsWith("偏多")) return "ok";
  if (text.startsWith("偏空")) return "bad";
  if (text.includes("分歧")) return "warn";
  return "muted";
}

function netText(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return "—";
  return value.toFixed(4).replace(/0+$/, "").replace(/\.$/, "");
}

function AddressLink({ href, children }: { href?: string; children: string }) {
  if (!href) return <span>{children}</span>;
  return (
    <a
      href={href}
      target="_blank"
      rel="noopener noreferrer"
      className="text-sky-300 underline decoration-sky-500/40 underline-offset-2 hover:text-sky-200"
    >
      {children}
    </a>
  );
}

function Holders({ holders }: { holders: HlHolder[] }) {
  if (!holders.length) {
    return <div className="px-2 py-3 text-xs text-slate-500">这一轮还没有每个人的明细。</div>;
  }
  return (
    <div className="overflow-x-auto bg-black/20">
      <table className="w-full min-w-[760px] text-left text-xs">
        <thead className="text-[10px] text-slate-500">
          <tr className="border-b border-surface-border/80">
            {["名次", "地址", "方向", "这个仓", "开仓价", "杠杆", "这个仓浮盈", "月盈利", "胜率"].map((label) => (
              <th key={label} className="px-2 py-1.5 font-normal">{label}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {holders.map((holder) => (
            <tr key={`${holder.rank}-${holder.name}`} className="border-b border-surface-border/40">
              <td className="px-2 py-1.5 tabular-nums text-slate-400">{holder.rank}</td>
              <td className="px-2 py-1.5 font-medium">
                <AddressLink href={holder.url}>{holder.name}</AddressLink>
              </td>
              <td className={`px-2 py-1.5 ${holder.side === "空" ? "text-status-bad" : holder.side === "多" ? "text-status-ok" : "text-slate-400"}`}>
                {holder.side}
              </td>
              <td className="px-2 py-1.5 tabular-nums">{holder.value}</td>
              <td className="px-2 py-1.5 tabular-nums">{holder.entry || "—"}</td>
              <td className="px-2 py-1.5 tabular-nums">{holder.leverage || "—"}</td>
              <td className={`px-2 py-1.5 tabular-nums ${signedTone(holder.upnl)}`}>{holder.upnl}</td>
              <td className={`px-2 py-1.5 tabular-nums ${signedTone(holder.pnl)}`}>{holder.pnl}</td>
              <td className="px-2 py-1.5 tabular-nums text-slate-300">{holder.winrate}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function rowStripe(index: number, extra = ""): string {
  return `border-b border-surface-border/60 hover:bg-accent/10 ${
    extra || (index % 2 === 0 ? "bg-white/[0.03]" : "")
  }`;
}

const VERDICT_RANK: Record<string, number> = { 偏多: 0, 偏空: 1, "分歧，不成信号": 2 };

function coinSortValue(row: HlCoin, key: string): number | string | null {
  if (key === "coin") return row.coin;
  if (key === "long_n") return row.long_n;
  if (key === "short_n") return row.short_n;
  if (key === "long_notional") return row.long_notional_n ?? null;
  if (key === "short_notional") return row.short_notional_n ?? null;
  if (key === "net") return row.net;
  if (key === "entry") return row.entry_n ?? null;
  if (key === "leverage") return row.leverage_n ?? null;
  if (key === "verdict") return VERDICT_RANK[row.verdict] ?? row.verdict;
  return null;
}

function CoinRows({ row, open, onToggle, index }: {
  row: HlCoin;
  open: boolean;
  onToggle: (coin: string) => void;
  index: number;
}) {
  return (
    <>
      <tr className={rowStripe(index)}>
        <td className="py-1.5 pr-3">
          <span className="inline-flex items-center gap-1">
            <button
              type="button"
              className="text-[10px] text-slate-500 hover:text-slate-200"
              onClick={() => onToggle(row.coin)}
            >
              {open ? "▾" : "▸"}
            </button>
            <BinanceChartLink symbol={row.coin} label={row.coin} />
          </span>
        </td>
        <td className="py-1.5 pr-3 tabular-nums">{row.long_n}</td>
        <td className="py-1.5 pr-3 tabular-nums">{row.short_n}</td>
        <td className="py-1.5 pr-3 tabular-nums">{row.long_notional || "—"}</td>
        <td className="py-1.5 pr-3 tabular-nums">{row.short_notional || "—"}</td>
        <td className={`py-1.5 pr-3 tabular-nums ${signedTone(row.net)}`}>{netText(row.net)}</td>
        <td className="py-1.5 pr-3 tabular-nums">{row.entry || "—"}</td>
        <td className="py-1.5 pr-3 tabular-nums">{row.leverage || "—"}</td>
        <td className="py-1.5 pr-3">
          <Badge tone={verdictTone(row.verdict)}>{row.verdict}</Badge>
          {row.stale ? <span className="ml-1"><Badge tone="warn">已走过开仓价</Badge></span> : null}
        </td>
      </tr>
      {open ? (
        <tr className="border-b border-surface-border/60">
          <td colSpan={9} className="pb-2">
            <Holders holders={row.holders ?? []} />
          </td>
        </tr>
      ) : null}
    </>
  );
}

function Consensus({ coins, selected, open, onToggle }: {
  coins: HlCoin[];
  selected: number;
  open: Record<string, boolean>;
  onToggle: (coin: string) => void;
}) {
  const { sorted, sort, toggle } = useTableSort(coins, coinSortValue);
  const head = "py-1.5 pr-3 font-normal";
  if (!selected) {
    return <div className="py-6 text-center text-xs text-slate-500">还没有入选地址，共识指数是空的。没过打分的人不算进来。</div>;
  }
  if (!coins.length) {
    return (
      <div className="py-6 text-center text-xs text-slate-500">
        入选了 {selected} 个地址。主流币没有人拿着，其他币也没凑满 3 个人。
      </div>
    );
  }
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[640px] text-left text-xs">
        <thead className="text-[10px] text-slate-500">
          <tr className="border-b border-surface-border">
            <SortTh label="币" sortKey="coin" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="做多人数" sortKey="long_n" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="做空人数" sortKey="short_n" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="多名义" sortKey="long_notional" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="空名义" sortKey="short_notional" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="净权重" sortKey="net" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="加权开仓价" sortKey="entry" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="加权杠杆" sortKey="leverage" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="结论" sortKey="verdict" sort={sort} onToggle={toggle} className={head} />
          </tr>
        </thead>
        <tbody>
          {sorted.map((row, index) => (
            <CoinRows key={row.coin} row={row} index={index} open={Boolean(open[row.coin])} onToggle={onToggle} />
          ))}
        </tbody>
      </table>
    </div>
  );
}

function actionTone(action: string): "ok" | "warn" | "bad" | "muted" {
  if (action === "开仓" || action === "加仓") return "ok";
  if (action === "减仓" || action === "平仓") return "warn";
  return "muted";
}

function PositionTable({ positions }: { positions: HlPosition[] }) {
  if (!positions.length) {
    return <div className="px-2 py-3 text-xs text-slate-500">现在没有合约仓。</div>;
  }
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[820px] text-left text-xs">
        <thead className="text-[10px] text-slate-500">
          <tr className="border-b border-surface-border">
            {["币", "方向", "名义", "开仓价", "杠杆", "浮盈", "离强平", "占权益"].map((label) => (
              <th key={label} className="py-1.5 pr-3 font-normal">{label}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {positions.map((position) => (
            <tr key={`${position.coin}-${position.side}`} className="border-b border-surface-border/60">
              <td className="py-1.5 pr-3 font-medium text-slate-100">{position.coin}</td>
              <td className={`py-1.5 pr-3 ${position.side === "空" ? "text-status-bad" : "text-status-ok"}`}>{position.side}</td>
              <td className="py-1.5 pr-3 tabular-nums">{position.value}</td>
              <td className="py-1.5 pr-3 tabular-nums">{position.entry}</td>
              <td className="py-1.5 pr-3 tabular-nums">{position.leverage}</td>
              <td className={`py-1.5 pr-3 tabular-nums ${signedTone(position.upnl)}`}>{position.upnl}</td>
              <td className="py-1.5 pr-3 tabular-nums">{position.liq_dist}</td>
              <td className="py-1.5 tabular-nums">{position.equity_share}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

const ACTION_RANK: Record<string, number> = { 开仓: 0, 加仓: 1, 减仓: 2, 平仓: 3 };

function actionSortValue(row: HlAction, key: string): number | string | null {
  if (key === "ts") return row.ts_s ?? null;
  if (key === "name") return row.name;
  if (key === "source") return row.source ?? "";
  if (key === "action") return ACTION_RANK[row.action] ?? row.action;
  if (key === "coin") return row.coin;
  if (key === "side") return row.side;
  if (key === "notional") return row.notional_n ?? null;
  if (key === "price") return row.price_n ?? null;
  if (key === "leverage") return row.leverage_n ?? null;
  return null;
}

const RELATION_RANK: Record<string, number> = {
  对做: 0,
  同向: 1,
  无法判定: 2,
  巨鲸接近对冲: 3,
  只有聪明钱: 4,
  只有巨鲸: 5,
};

function relationTone(text: string): "ok" | "warn" | "bad" | "muted" {
  if (text === "同向") return "ok";
  if (text === "对做") return "bad";
  if (text === "无法判定" || text === "巨鲸接近对冲") return "warn";
  return "muted";
}

function sideTone(text: string): string {
  if (text === "偏多" || text === "净多") return "text-status-ok";
  if (text === "偏空" || text === "净空") return "text-status-bad";
  if (text === "分歧" || text === "接近对冲") return "text-amber-300";
  return "text-slate-400";
}

function peopleText(longN: number, shortN: number): string {
  if (!longN && !shortN) return "—";
  return `${longN}多 ${shortN}空`;
}

function alignmentSortValue(row: HlAlignment, key: string): number | string | null {
  if (key === "coin") return row.coin;
  if (key === "relation") return RELATION_RANK[row.relation] ?? row.relation;
  if (key === "smart") return row.smart;
  if (key === "smart_people") return row.smart_long_n + row.smart_short_n;
  if (key === "smart_long") return row.smart_long_notional_n ?? null;
  if (key === "smart_short") return row.smart_short_notional_n ?? null;
  if (key === "whale") return row.whale;
  if (key === "whale_long") return row.whale_long_notional_n ?? null;
  if (key === "whale_short") return row.whale_short_notional_n ?? null;
  if (key === "top") return row.whale_top_n ?? null;
  if (key === "share") return row.share_n ?? null;
  return null;
}

function AlignmentTable({ rows }: { rows: HlAlignment[] }) {
  const { sorted, sort, toggle } = useTableSort(rows, alignmentSortValue);
  if (!rows.length) {
    return <div className="py-6 text-center text-xs text-slate-500">对照还没算出来。要等共识和巨鲸榜都有数。</div>;
  }
  const head = "py-1.5 pr-3 font-normal";
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[1080px] text-left text-xs">
        <thead className="text-[10px] text-slate-500">
          <tr className="border-b border-surface-border">
            <SortTh label="币" sortKey="coin" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="对照" sortKey="relation" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="聪明钱" sortKey="smart" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="人数" sortKey="smart_people" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="聪明钱多" sortKey="smart_long" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="聪明钱空" sortKey="smart_short" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="巨鲸" sortKey="whale" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="巨鲸多" sortKey="whale_long" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="巨鲸空" sortKey="whale_short" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="最大一笔" sortKey="top" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="集中度" sortKey="share" sort={sort} onToggle={toggle} className={head} />
          </tr>
        </thead>
        <tbody>
          {sorted.map((row, index) => (
            <tr key={row.coin} className={rowStripe(index)}>
              <td className="py-1.5 pr-3 font-medium">
                <BinanceChartLink symbol={row.coin} label={row.coin} />
              </td>
              <td className="py-1.5 pr-3"><Badge tone={relationTone(row.relation)}>{row.relation}</Badge></td>
              <td className={`py-1.5 pr-3 ${sideTone(row.smart)}`}>
                {row.smart === "无" ? "—" : row.smart}
                {row.smart_stale ? <span className="ml-1 text-[10px] text-amber-300/80">已走过开仓价</span> : null}
              </td>
              <td className="py-1.5 pr-3 tabular-nums text-slate-300">{peopleText(row.smart_long_n, row.smart_short_n)}</td>
              <td className="py-1.5 pr-3 tabular-nums">{row.smart_long}</td>
              <td className="py-1.5 pr-3 tabular-nums">{row.smart_short}</td>
              <td className={`py-1.5 pr-3 ${sideTone(row.whale)}`}>{row.whale === "无" ? "—" : row.whale}</td>
              <td className="py-1.5 pr-3 tabular-nums">{row.whale_long}</td>
              <td className="py-1.5 pr-3 tabular-nums">{row.whale_short}</td>
              <td className="py-1.5 pr-3 tabular-nums">{row.whale_top}</td>
              <td className="py-1.5 tabular-nums text-slate-300">{row.share}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function ActionFeed({ actions }: { actions: HlAction[] }) {
  const { sorted, sort, toggle } = useTableSort(actions, actionSortValue);
  if (!actions.length) {
    return <div className="py-6 text-center text-xs text-slate-500">还没有超过 1 万美元的动作。开仓、加仓、减仓、平仓会出现在这里。</div>;
  }
  const head = "py-1.5 pr-3 font-normal";
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[860px] text-left text-xs">
        <thead className="text-[10px] text-slate-500">
          <tr className="border-b border-surface-border">
            <SortTh label="时间" sortKey="ts" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="地址" sortKey="name" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="来源" sortKey="source" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="动作" sortKey="action" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="币" sortKey="coin" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="方向" sortKey="side" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="名义" sortKey="notional" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="成交价" sortKey="price" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="杠杆" sortKey="leverage" sort={sort} onToggle={toggle} className={head} />
          </tr>
        </thead>
        <tbody>
          {sorted.map((row, index) => (
            <tr
              key={`${row.ts}-${row.name}-${row.coin}-${row.action}-${index}`}
              className={`border-b border-surface-border/60 ${index % 2 === 0 ? "bg-white/[0.03]" : ""} hover:bg-accent/10`}
            >
              <td className="py-1.5 pr-3 tabular-nums text-slate-400">{row.ts}</td>
              <td className="py-1.5 pr-3 font-medium"><AddressLink href={row.url}>{row.name}</AddressLink></td>
              <td className="py-1.5 pr-3 text-slate-300">{row.source || "—"}</td>
              <td className="py-1.5 pr-3"><Badge tone={actionTone(row.action)}>{row.action}</Badge></td>
              <td className="py-1.5 pr-3 font-medium">
                <BinanceChartLink symbol={row.coin} label={row.coin} />
              </td>
              <td className={`py-1.5 pr-3 ${row.side === "空" ? "text-status-bad" : "text-status-ok"}`}>{row.side}</td>
              <td className="py-1.5 pr-3 tabular-nums">{row.notional}</td>
              <td className="py-1.5 pr-3 tabular-nums">{row.price}</td>
              <td className="py-1.5 tabular-nums">{row.leverage}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Books({ books, open, onToggle }: {
  books: HlBook[];
  open: Record<string, boolean>;
  onToggle: (address: string) => void;
}) {
  if (!books.length) {
    return <div className="py-6 text-center text-xs text-slate-500">入选地址的现仓还没记下来。</div>;
  }
  return (
    <div className="space-y-1">
      {books.map((book) => {
        const shown = Boolean(open[book.address]);
        return (
          <div key={book.address} className="border-b border-surface-border/60">
            <button
              type="button"
              className="flex w-full items-baseline gap-3 py-1.5 text-left text-xs"
              onClick={() => onToggle(book.address)}
            >
              <span className="text-[10px] text-slate-500">{shown ? "▾" : "▸"}</span>
              <span className="font-medium text-slate-100">{book.name}</span>
              <span className="text-slate-500">权益 {book.equity}</span>
              <span className="text-slate-500">{book.positions.length} 个仓</span>
            </button>
            {shown ? <PositionTable positions={book.positions} /> : null}
          </div>
        );
      })}
    </div>
  );
}

function whaleSortValue(row: HlWhalePosition, key: string): number | string | null {
  if (key === "name") return row.name;
  if (key === "coin") return row.coin;
  if (key === "side") return row.side;
  if (key === "value") return row.value_n ?? null;
  if (key === "entry") return row.entry_n ?? null;
  if (key === "leverage") return row.leverage_n ?? null;
  if (key === "upnl") return row.upnl_n ?? null;
  if (key === "liq") return row.liq_n ?? null;
  if (key === "share") return row.share_n ?? null;
  return null;
}

function Whales({ whales }: { whales: HlReport["whales"] }) {
  const positions = whales?.positions ?? [];
  const { sorted, sort, toggle } = useTableSort(positions, whaleSortValue);
  const hlp = whales?.hlp;
  const head = "py-1.5 pr-3 font-normal";
  if (!positions.length && !hlp) {
    return <div className="py-6 text-center text-xs text-slate-500">巨鲸榜还没算。权益最大的地址要逐个看仓，大约一两分钟。</div>;
  }
  return (
    <div className="space-y-3">
      {hlp ? (
        <div className="text-xs text-slate-300">
          <span className="font-medium text-slate-100">{hlp.name || "HLP"}</span>
          <span className="ml-2 text-slate-400">权益 {hlp.equity}</span>
          <span className={`ml-2 tabular-nums ${signedTone(hlp.net)}`}>净敞口 {hlp.net}</span>
          <span className="ml-2 text-slate-500">总名义 {hlp.gross}</span>
          {(hlp.coins ?? []).length ? (
            <div className="mt-1 flex flex-wrap gap-x-3 gap-y-1 text-[10px] text-slate-400">
              {hlp.coins?.map((coin) => (
                <span key={coin.coin}>
                  <BinanceChartLink symbol={coin.coin} label={coin.coin} />{" "}
                  <span className="text-slate-500">多 {coin.long} 空 {coin.short}</span>{" "}
                  <span className={signedTone(coin.net)}>净 {coin.net}</span>
                </span>
              ))}
            </div>
          ) : null}
        </div>
      ) : null}
      <div className="overflow-x-auto">
        <table className="w-full min-w-[860px] text-left text-xs">
          <thead className="text-[10px] text-slate-500">
            <tr className="border-b border-surface-border">
              <SortTh label="地址" sortKey="name" sort={sort} onToggle={toggle} className={head} />
              <SortTh label="币" sortKey="coin" sort={sort} onToggle={toggle} className={head} />
              <SortTh label="方向" sortKey="side" sort={sort} onToggle={toggle} className={head} />
              <SortTh label="名义" sortKey="value" sort={sort} onToggle={toggle} className={head} />
              <SortTh label="开仓价" sortKey="entry" sort={sort} onToggle={toggle} className={head} />
              <SortTh label="杠杆" sortKey="leverage" sort={sort} onToggle={toggle} className={head} />
              <SortTh label="浮盈" sortKey="upnl" sort={sort} onToggle={toggle} className={head} />
              <SortTh label="离强平" sortKey="liq" sort={sort} onToggle={toggle} className={head} />
              <SortTh label="占权益" sortKey="share" sort={sort} onToggle={toggle} className={head} />
            </tr>
          </thead>
          <tbody>
            {sorted.map((position, index) => (
              <tr key={`${position.url}-${position.coin}-${index}`} className={rowStripe(index)}>
                <td className="py-1.5 pr-3 font-medium"><AddressLink href={position.url}>{position.name}</AddressLink></td>
                <td className="py-1.5 pr-3 font-medium"><BinanceChartLink symbol={position.coin} label={position.coin} /></td>
                <td className={`py-1.5 pr-3 ${position.side === "空" ? "text-status-bad" : "text-status-ok"}`}>{position.side}</td>
                <td className="py-1.5 pr-3 tabular-nums">{position.value}</td>
                <td className="py-1.5 pr-3 tabular-nums">{position.entry}</td>
                <td className="py-1.5 pr-3 tabular-nums">{position.leverage}</td>
                <td className={`py-1.5 pr-3 tabular-nums ${signedTone(position.upnl)}`}>{position.upnl}</td>
                <td className="py-1.5 pr-3 tabular-nums">{position.liq_dist}</td>
                <td className="py-1.5 tabular-nums">{position.equity_share}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function scoreSortValue(row: HlRow, key: string): number | string | null {
  if (key === "rank") return row.rank;
  if (key === "name") return row.name;
  if (key === "verdict") return row.verdict;
  if (key === "copy") return row.copy_n ?? null;
  if (key === "pnl") return row.pnl_n ?? null;
  if (key === "roi") return row.roi_n ?? null;
  if (key === "win") return row.win_n ?? null;
  if (key === "pf") return row.pf_n ?? null;
  if (key === "closed") return row.closed_n ?? null;
  if (key === "orders") return row.orders_n ?? null;
  return null;
}

function ScoreTable({ rows }: { rows: HlRow[] }) {
  const { sorted, sort, toggle } = useTableSort(rows, scoreSortValue);
  const head = "py-1.5 pr-3 font-normal";
  if (!rows.length) {
    return <div className="py-6 text-center text-xs text-slate-500">还没有打分记录。</div>;
  }
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[980px] text-left text-xs">
        <thead className="text-[10px] text-slate-500">
          <tr className="border-b border-surface-border">
            <SortTh label="名次" sortKey="rank" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="地址" sortKey="name" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="结论" sortKey="verdict" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="若跟 1 万美元" sortKey="copy" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="盈亏" sortKey="pnl" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="收益率" sortKey="roi" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="胜率" sortKey="win" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="盈亏比" sortKey="pf" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="已平仓" sortKey="closed" sort={sort} onToggle={toggle} className={head} />
            <SortTh label="每小时笔数" sortKey="orders" sort={sort} onToggle={toggle} className={head} />
          </tr>
        </thead>
        <tbody>
          {sorted.map((row, index) => (
            <tr
              key={`${row.rank}-${row.address}`}
              className={rowStripe(index, row.selected ? "bg-status-ok/[0.07]" : "")}
            >
              <td className="py-1.5 pr-3 tabular-nums text-slate-400">{row.rank}</td>
              <td className="py-1.5 pr-3 font-medium">
                <AddressLink href={row.url}>{row.name}</AddressLink>
              </td>
              <td className="py-1.5 pr-3"><Badge tone={verdictTone(row.verdict)}>{row.verdict}</Badge></td>
              <td className={`py-1.5 pr-3 tabular-nums ${signedTone(row.copy_pnl)}`}>{row.copy_pnl || "样本不全"}</td>
              <td className={`py-1.5 pr-3 tabular-nums ${signedTone(row.pnl)}`}>{row.pnl}</td>
              <td className={`py-1.5 pr-3 tabular-nums ${signedTone(row.roi)}`}>{row.roi}</td>
              <td className="py-1.5 pr-3 tabular-nums">{row.winrate}</td>
              <td className="py-1.5 pr-3 tabular-nums">{row.pf}</td>
              <td className="py-1.5 pr-3 tabular-nums">{row.closed}</td>
              <td className="py-1.5 tabular-nums text-slate-300">{row.orders_per_hour}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function HyperliquidPage() {
  const q = useHlReport();
  const [open, setOpen] = useState<Record<string, boolean>>({});
  const [openBook, setOpenBook] = useState<Record<string, boolean>>({});
  const [filter, setFilter] = useState<ScoreFilter>("all");
  if (q.isLoading) return <Loading />;
  if (q.error) return <ErrorBox message={String(q.error)} />;
  const data = q.data;
  if (!data) return <ErrorBox message="Hyperliquid 观察没有数据" />;
  if (data.error) return <ErrorBox message={data.error} />;

  const rows = data.rows ?? [];
  const shown = filter === "picked" ? rows.filter((row) => row.selected) : rows;
  const coins = data.consensus?.coins ?? [];
  const picked = data.consensus?.selected ?? data.selected ?? 0;
  const skipped = data.skipped ?? {};

  return (
    <div className="space-y-3">
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Metric dense label="打分时间" value={data.ready ? data.scored_at || "—" : "还没有"} />
        <Metric dense label="范围" value={data.ready ? `${data.window || "—"} · 按${data.metric || "—"}` : "—"} />
        <Metric dense label="入选" value={data.ready ? `${data.selected ?? 0} / ${data.total ?? 0}` : "—"} tone="text-status-ok" />
        <Metric
          dense
          label="已跳过"
          value={data.ready ? `${skipped.bot ?? 0} 机器人 · ${skipped.vault ?? 0} 金库` : "—"}
        />
      </div>

      <Card
        dense
        title="动作"
        subtitle="入选地址，以及巨鲸榜上名义最大的那些地址。同一个地址只记一条。小于 1 万美元不显示，但仍计入内部仓。纳入时手里的仓不算新开仓。新开仓若杠杆未知，会补一次当前杠杆，标成「当前」，不是开仓当时的杠杆。"
      >
        <ActionFeed actions={data.actions ?? []} />
      </Card>

      <Card
        dense
        title="现在的仓"
        subtitle="点开地址看全部合约仓：开仓价、杠杆、浮盈、离强平多远、占他自己权益的比例。"
      >
        <Books
          books={data.books ?? []}
          open={openBook}
          onToggle={(address) => setOpenBook((prev) => ({ ...prev, [address]: !prev[address] }))}
        />
      </Card>

      <Card
        dense
        title="对照"
        subtitle="聪明钱沿用原来的共识，不重算。巨鲸只比名义，已经入选的地址不重复算进来。聪明钱分歧就写无法判定，不跟巨鲸改方向。净额不到总名义一成，巨鲸算接近对冲。这行只说明现在各站哪边，不是开仓信号。"
      >
        <AlignmentTable rows={data.alignment ?? []} />
      </Card>

      <Card
        dense
        title="共识指数"
        subtitle="人数共识还是原来的算法。多名义、空名义、加权开仓价、加权杠杆是现在拿着的价和杠杆。价格已经走到开仓价有利的一侧，就标成已走过开仓价，不当新信号。"
      >
        <Consensus
          coins={coins}
          selected={picked}
          open={open}
          onToggle={(coin) => setOpen((prev) => ({ ...prev, [coin]: !prev[coin] }))}
        />
      </Card>

      <Card
        dense
        title="打分"
        subtitle="先按月盈亏往下找。一天平均超过 20 笔，或一分钟超过 15 笔、一小时超过 40 笔，以及这段时间没有合约成交的金库，先剔除。入选要已平仓至少 10 笔、胜率至少 55%、盈亏比至少 1.5。若跟 1 万美元是纸面账，这一页不下单。"
      >
        <div className="mb-2">
          <PageTabs
            inline
            active={filter}
            onChange={setFilter}
            tabs={[
              { id: "all", label: "全部", hint: String(rows.length) },
              { id: "picked", label: "只看入选", hint: String(data.selected ?? 0) },
            ]}
          />
        </div>
        <ScoreTable rows={shown} />
        <div className="mt-2 text-[10px] text-slate-600">
          每 10 秒刷新。打分大约每小时重算一次。
          {skipped.looked ? ` 这一轮看过 ${skipped.looked} 个地址。` : ""}
        </div>
      </Card>

      <Card
        dense
        title="巨鲸"
        subtitle="不看胜率。这是权益靠前、而且这个月有成交的地址里，名义最大的仓，不是全市场。HLP 单独算，母账户和子账户不重复计，多边、空边、净额都留着。"
      >
        <Whales whales={data.whales} />
      </Card>
    </div>
  );
}
