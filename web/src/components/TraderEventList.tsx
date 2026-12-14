import { memo } from "react";
import { Link } from "react-router-dom";
import { Badge } from "./ui";
import { num, px, time } from "../lib/format";
import type { TraderEvent } from "../types/traderResearch";

const platformName = { hl: "Hyperliquid", binance: "币安" };
const priceLabel: Record<TraderEvent["price_kind"], string> = {
  fill: "成交价", order_average: "订单均价", position_close_average: "公开平仓均价",
};

export function isBtcAction(event: TraderEvent) {
  return event.platform === "hl" ? event.coin === "BTC" : event.coin === "BTCUSDT";
}

export function TraderEventList({ events, linkRadar = false, limit = 30 }: {
  events: TraderEvent[]; linkRadar?: boolean; limit?: number;
}) {
  return events.length ? <ul className="divide-y divide-surface-border">
    {events.slice(0, limit).map((event) => <li key={event.id} className="py-2 text-xs">
      <div className="flex flex-wrap items-center gap-1.5 text-slate-200">
        <span className="break-all font-semibold">{event.name}</span>
        <span>{event.coin} · {event.action}</span>
        {event.whale ? <Badge tone="accent">巨鲸</Badge> : null}
        {event.smart ? <Badge tone="ok">聪明钱</Badge> : null}
        {event.automated ? <Badge tone="warn">疑似自动化</Badge> : null}
      </div>
      <div className="mt-1 text-slate-400">
        {platformName[event.platform]} · {time(event.time)} · {num(event.notional, 0)} USD
         · {priceLabel[event.price_kind]} {px(event.price)}
        {linkRadar && isBtcAction(event) ? <Link className="ml-2 text-accent" to={`/radar?at=${Math.floor(event.time)}`}>图上看</Link> : null}
      </div>
    </li>)}
  </ul> : <p className="py-4 text-xs text-slate-500">当前范围暂无已采集动作</p>;
}

const actionClock = new Intl.DateTimeFormat("zh-CN", {
  month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit", timeZone: "Asia/Shanghai", hour12: false,
});
const displayedAmount = new Intl.NumberFormat("zh-CN", { maximumFractionDigits: 0 });
const accountAddress = /^0x[\da-f]{40}$/i;

export function compactAmount(amount: number) {
  return amount >= 10_000 ? `${num(amount / 10_000, 2)} 万 USD` : `${displayedAmount.format(amount)} USD`;
}

export function readableCoin(event: TraderEvent) {
  return event.coin.replace(/^xyz:/, "").replace(/USDT$/, "");
}

export const TraderActionGroups = memo(function TraderActionGroups({ events, limit, onSelect, onReplay }: {
  events: TraderEvent[]; limit: number; onSelect: (time: number) => void;
  onReplay?: (event: TraderEvent) => void;
}) {
  if (!events.length) return <p className="py-4 text-xs text-slate-400">这段时间没有已采集的动作</p>;

  const groups = new Map<string, TraderEvent[]>();
  for (const event of events) {
    const key = event.platform + ":" + event.trader_id;
    const group = groups.get(key);
    if (group) group.push(event);
    else groups.set(key, [event]);
  }

  return <div className="divide-y divide-surface-border">
    {[...groups.entries()].slice(0, limit).map(([key, group]) => {
      const latest = group[0];
      const name = accountAddress.test(latest.name)
        ? `${platformName[latest.platform]} ${latest.name.slice(0, 6)}…${latest.name.slice(-4)}`
        : latest.name === latest.trader_id ? `${platformName[latest.platform]} · 尾号 ${latest.name.slice(-4)}` : latest.name;
      const assets = [...new Set(group.map(readableCoin))];
      return <details key={key} className="py-2">
        <summary className="cursor-pointer text-xs text-slate-300">
          <span className="ml-1 break-words font-semibold text-slate-100">{name}</span>
          {latest.whale ? <span className="ml-1"><Badge tone="accent">巨鲸</Badge></span> : null}
          {latest.smart ? <span className="ml-1"><Badge tone="ok">聪明钱</Badge></span> : null}
          <span className="ml-1.5 whitespace-nowrap text-slate-400">{group.length} 笔</span>
          <span className="mt-1 flex flex-wrap items-baseline gap-x-2 gap-y-0.5 pl-3.5">
            <span className="font-medium text-slate-200">{readableCoin(latest)} · {latest.action}</span>
            <span className="tabular-nums text-slate-300">{compactAmount(latest.notional)}</span>
            <span className="ml-auto whitespace-nowrap text-slate-400">{actionClock.format(latest.time * 1000)}</span>
          </span>
          {assets.length > 1 ? <span className="mt-1 block truncate pl-3.5 text-[11px] text-slate-400">
            还动了 {assets.slice(1, 4).join("、")}{assets.length > 4 ? ` 等 ${assets.length - 1} 个币` : ""}
          </span> : null}
        </summary>
        <div className="mt-2 space-y-1.5 border-l border-surface-border pl-2 text-[11px] text-slate-400">
          <div className="break-all">{platformName[latest.platform]} · {latest.trader_id}</div>
          {group.slice(0, 30).map((event) => <div key={event.id} className="border-t border-surface-border/70 pt-1.5">
            <div className="flex flex-wrap items-baseline gap-x-1.5">
              <span className="font-medium text-slate-200">{event.coin} · {event.action}</span>
              <span>{displayedAmount.format(event.notional)} USD</span>
              {isBtcAction(event) ? <button type="button" className="ml-auto text-accent"
                onClick={() => onSelect(event.time)}>定位 K 线</button> : null}
            </div>
            <div>{time(event.time)} · {priceLabel[event.price_kind]} {px(event.price)}</div>
            {event.source_id ? <div className="break-all">来源记录 {event.source_id} · {event.observed_at
              ? `首次看到 ${time(event.observed_at)}` : "历史导入"}</div> : null}
            {onReplay && isBtcAction(event) && /开|加/.test(event.action) ? (
              <button type="button" className="mt-1 text-accent" onClick={() => onReplay(event)}>回看之后的行情</button>
            ) : null}
          </div>)}
          {group.length > 30 ? <div>当前展示最新 30 笔</div> : null}
        </div>
      </details>;
    })}
    {groups.size > limit ? <p className="py-2 text-xs text-slate-400">显示最近有动作的 {limit} 位，共 {groups.size} 位</p> : null}
  </div>;
});
