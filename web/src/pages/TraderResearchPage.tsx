import { useMemo, useState, type FormEvent } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { api } from "../api";
import { compactAmount, isBtcAction, readableCoin, TraderEventList } from "../components/TraderEventList";
import { TraderPnlChart } from "../components/TraderPnlChart";
import { Badge, Card, ErrorBox, Modal, PageTabs } from "../components/ui";
import { num, pct, retTone, time } from "../lib/format";
import type { TradeWindow, TraderEvent, TraderPlatform, TraderProfile, TraderWatch } from "../types/traderResearch";

const control = "rounded-md border border-surface-border bg-black/20 px-2 py-1.5 text-xs text-slate-200";
const button = "rounded-md border border-surface-border px-2.5 py-1.5 text-xs text-accent hover:border-accent disabled:opacity-50";
const platformName = { hl: "Hyperliquid", binance: "币安" };
const blank: TraderWatch = { platform: "hl", id: "", alias: "", note: "", tags: [], pinned: false, status: "watch" };
const rank = { 已验证: 0, 待观察: 1, 待核验: 2 };

type View = "overview" | "discover" | "watch" | "activity";

const shortTime = new Intl.DateTimeFormat("zh-CN", {
  month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit",
  timeZone: "Asia/Shanghai", hour12: false,
});

function accountKey(item: Pick<TraderWatch, "platform" | "id">) {
  return item.platform + ":" + item.id;
}

export function TraderResearchPage() {
  const client = useQueryClient();
  const [view, setView] = useState<View>("overview");
  const [inspecting, setInspecting] = useState<string | null>(null);
  const [platform, setPlatform] = useState<TraderPlatform | "all">("all");
  const [filter, setFilter] = useState("all");
  const [search, setSearch] = useState("");
  const [blocked, setBlocked] = useState(false);
  const [edit, setEdit] = useState<TraderWatch | null>(null);
  const [fixedAccount, setFixedAccount] = useState(false);
  const [onlyWatched, setOnlyWatched] = useState(true);
  const research = useQuery({ queryKey: ["trader-research"], queryFn: api.traderResearch, refetchInterval: 30_000 });
  const activity = useQuery({
    queryKey: ["trader-activity"], queryFn: api.traderActivity, enabled: view === "overview" || view === "activity" || inspecting !== null, refetchInterval: 30_000,
  });
  const save = useMutation({
    mutationFn: api.saveTraderWatch,
    onSuccess: async (data) => {
      client.setQueryData<typeof research.data>(["trader-research"], (prev) =>
        prev && { ...prev, watchlist: data.watchlist },
      );
      setEdit(null);
      await Promise.all(["trader-research", "trader-activity", "trader-radar"].map((key) =>
        client.invalidateQueries({ queryKey: [key] })));
    },
  });
  const entries = research.data?.watchlist ?? [];
  const saved = new Map(entries.map((item) => [accountKey(item), item]));
  const profiles = research.data?.profiles ?? [];
  const profileById = new Map(profiles.map((item) => [accountKey(item), item]));
  const watched = entries.filter((entry) => entry.status === "watch")
    .sort((a, b) => Number(b.pinned) - Number(a.pinned));
  const activityById = useMemo(() => {
    const groups = new Map<string, TraderEvent[]>();
    for (const event of activity.data?.events ?? []) {
      const key = accountKey({ platform: event.platform, id: event.trader_id });
      const events = groups.get(key);
      if (events) events.push(event);
      else groups.set(key, [event]);
    }
    return groups;
  }, [activity.data?.events]);
  const actionCount = (key: string) => activity.data?.counts?.[key] ?? activityById.get(key)?.length ?? 0;
  const watchedActionCount = watched.reduce((sum, entry) => sum + actionCount(accountKey(entry)), 0);
  const checked = profiles.filter((profile) => profile.updated_at).length;
  const qualified = profiles.filter((profile) => saved.get(accountKey(profile))?.status !== "blocked" &&
    profile.classification !== "待核验" && !profile.automation.length)
    .sort((a, b) => rank[a.classification] - rank[b.classification]);
  const inspectedProfile = inspecting ? profileById.get(inspecting) : undefined;
  const inspectedEntry = inspecting ? saved.get(inspecting) : undefined;
  const inspectedAccount = inspectedEntry ?? inspectedProfile;
  const inspectedActivity = inspecting ? activityById.get(inspecting) ?? [] : [];
  const needle = search.trim().toLowerCase();
  const visible = profiles.filter((profile) => {
    const entry = saved.get(accountKey(profile));
    const matches = [profile.id, profile.name, entry?.alias, ...(entry?.tags ?? [])]
      .some((value) => value?.toLowerCase().includes(needle));
    return matches && entry?.status !== "blocked" && (platform === "all" || profile.platform === platform) &&
      (filter === "automation" ? profile.automation.length > 0 : profile.automation.length === 0) &&
      (filter !== "whale" || profile.whale) &&
      (filter !== "smart" || profile.classification !== "待核验");
  }).sort((a, b) => rank[a.classification] - rank[b.classification] || Number(b.whale) - Number(a.whale));

  function open(initial: TraderWatch) {
    save.reset();
    setFixedAccount(Boolean(initial.id));
    setEdit(initial);
  }

  function submit(event: FormEvent) {
    event.preventDefault();
    if (edit) save.mutate(edit);
  }

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h1 className="text-lg font-semibold text-slate-100">交易员观察</h1>
        <div className="flex items-center gap-3">
          <Link className="text-xs text-slate-400 hover:text-accent" to="/hyperliquid/details">HL 原始明细</Link>
          <button type="button" className={button} onClick={() => open(blank)}>添加交易员</button>
        </div>
      </div>
      <PageTabs<View> dense active={view} onChange={setView}
        tabs={[{ id: "overview", label: "概览" }, { id: "discover", label: "发现" },
          { id: "watch", label: "我的名单" }, { id: "activity", label: "动态" }]} />
      {research.error ? <ErrorBox message={String(research.error)} /> : null}

      {view === "overview" ? (
        <div className="space-y-3">
          <dl className="grid grid-cols-3 gap-2">
            <OverviewStat label="我的关注" value={research.data ? `${watched.length} 位` : "—"} />
            <OverviewStat label="关注动作 · 24 小时"
              value={activity.error ? "暂不可用" : research.data && activity.data ? `${watchedActionCount} 笔` : "—"} />
            <OverviewStat label="通过历史初筛" value={research.data ? `${qualified.length} 位` : "—"}
              detail={research.data ? `已核对 ${checked} / ${profiles.length} 个账户` : undefined} />
          </dl>

          <Card dense title="关注的人" subtitle="点名字看盈亏曲线和公开动作">
            {!watched.length ? <div className="flex flex-wrap items-center gap-3 py-2 text-xs text-slate-400">
              {research.isLoading ? "正在读取关注名单…" : "暂无关注的交易员"}
              {research.data ? <button type="button" className={button} onClick={() => setView("discover")}>去发现</button> : null}
            </div> : (
              <div className="grid gap-2 sm:grid-cols-2 xl:grid-cols-4">
                {watched.map((entry) => {
                  const key = accountKey(entry);
                  const profile = profileById.get(key);
                  const actions = activityById.get(key) ?? [];
                  const latest = actions[0];
                  return <article key={key} className="flex min-w-0 flex-col gap-3 rounded-md border border-surface-border bg-black/10 p-3">
                    <div>
                      <button type="button" onClick={() => setInspecting(key)}
                        className="max-w-full break-all text-left text-sm font-semibold text-slate-100 hover:text-accent">
                        {traderName(entry.id, entry.alias || profile?.name)}
                      </button>
                      <div className="mt-1 flex flex-wrap items-center gap-1.5 text-xs text-slate-400">
                        <span>{platformName[entry.platform]}</span><ProfileBadges profile={profile} />
                      </div>
                    </div>
                    <PerformanceSnapshot profile={profile} />
                    {profile?.long_notional != null && profile.short_notional != null ? <div className="text-xs text-slate-400"
                      title={profile.updated_at ? time(profile.updated_at) : undefined}>
                      可见仓位 · 多 {compactAmount(profile.long_notional)} / 空 {compactAmount(profile.short_notional)}
                    </div> : null}
                    <div className="border-t border-surface-border pt-2 text-xs">
                      <div className="mb-1 text-slate-400">近 24 小时公开动作</div>
                      {latest ? <>
                        <div className="flex flex-wrap gap-x-2 gap-y-1 text-slate-200">
                          <span>{readableCoin(latest)} · {latest.action}</span>
                          <span className="tabular-nums">{compactAmount(latest.notional)}</span>
                        </div>
                        <div className="mt-1 flex flex-wrap items-baseline gap-x-2 gap-y-1 text-slate-400">
                          <span>{shortTime.format(latest.time * 1000)} · 近 24 小时 {actionCount(key)} 笔</span>
                          {isBtcAction(latest) ? <Link to={`/radar?at=${Math.floor(latest.time)}`} className="text-accent">看 K 线</Link> : null}
                        </div>
                      </> : <p className="text-slate-400">
                        {activity.error ? "动作暂不可用" : activity.isLoading ? "正在读取…"
                          : profile?.action_coverage?.includes("未接入") ? "逐笔数据未接入"
                          : profile?.action_coverage === "公开记录暂不可用" ? "公开记录暂不可用"
                          : profile?.updated_at ? "近 24 小时暂无已采集动作" : "等待采集"}
                      </p>}
                      {profile?.action_coverage === "订单不完整" || profile?.action_coverage === "仅公开平仓" ?
                        <div className="mt-1 text-slate-400">资料覆盖 · {profile.action_coverage}</div> : null}
                    </div>
                  </article>;
                })}
              </div>
            )}
          </Card>

          <Card dense title="通过初筛的人" subtitle="待观察需用入选后的新成交验证">
            {qualified.length ? <div className="divide-y divide-surface-border">
              {qualified.slice(0, 5).map((profile) => {
                const key = accountKey(profile);
                const entry = saved.get(key);
                return <div key={key} className="grid items-center gap-2 py-2.5 sm:grid-cols-[minmax(12rem,1fr)_minmax(14rem,1fr)_auto]">
                  <div className="flex min-w-0 flex-wrap items-center gap-x-1.5 gap-y-1 text-xs text-slate-400">
                    <button type="button" className="max-w-full break-all text-left font-medium text-slate-200 hover:text-accent"
                      onClick={() => setInspecting(key)}>{traderName(profile.id, entry?.alias || profile.name)}</button>
                    <span>{platformName[profile.platform]}</span><ProfileBadges profile={profile} />
                  </div>
                  <PerformanceSnapshot profile={profile} inline />
                  <div className="justify-self-start sm:justify-self-end">
                    <button type="button" className={button} onClick={() => open(entry ?? { ...blank, id: profile.id, platform: profile.platform })}>
                      {entry ? "管理" : "加入名单"}
                    </button>
                  </div>
                </div>;
              })}
            </div> : <p className="py-2 text-xs text-slate-400">{research.isLoading ? "正在读取筛选结果…" : "暂无通过历史初筛的账户"}</p>}
            <button type="button" className="mt-2 text-xs text-accent hover:underline" onClick={() => setView("discover")}>查看全部候选</button>
          </Card>
        </div>
      ) : null}

      {view === "discover" ? (
        <Card dense>
          <div className="mb-3 flex flex-wrap items-center gap-2">
            <select className={control} aria-label="交易所" value={platform}
              onChange={(event) => setPlatform(event.target.value as typeof platform)}>
              <option value="all">全部平台</option><option value="hl">Hyperliquid</option><option value="binance">币安</option>
            </select>
            <select className={control} aria-label="类型" value={filter} onChange={(event) => setFilter(event.target.value)}>
              <option value="all">全部候选</option><option value="smart">聪明钱候选 / 已验证</option>
              <option value="whale">巨鲸</option><option value="automation">疑似自动化</option>
            </select>
            <input className={control} aria-label="名称或账号" placeholder="名称、地址或标签" value={search}
              onChange={(event) => setSearch(event.target.value)} />
          </div>
          <div className="mb-2 flex flex-wrap gap-x-4 gap-y-1 text-xs text-slate-500">
            {(["hl", "binance"] as const).map((venue) => {
              const state = research.data?.status[venue];
              return <span key={venue} title={state?.error || undefined} className={state?.ok === false ? "text-status-warn" : ""}>
                {platformName[venue]} · {state?.ok ? time(state.updated_at) : state ? "来源暂不可用" : "等待采集"}
              </span>;
            })}
          </div>
          <details className="mb-3 border-b border-surface-border pb-2 text-xs text-slate-400">
            <summary className="cursor-pointer text-slate-300">币安市场背景 · 24 小时汇总</summary>
            {(research.data?.market_flow ?? []).slice(0, 10).map((flow) =>
              <div key={flow.symbol} className="mt-1 tabular-nums">
                {flow.symbol} · 多 {num(flow.long, 0)} · 空 {num(flow.short, 0)} USDT
              </div>)}
            {research.data?.market_flow.length ? <div className="mt-1">采集时间 {time(research.data.market_flow[0].time)}</div>
              : <div>{research.data?.status.binance_flow?.error || "等待市场汇总"}</div>}
          </details>
          {visible.length ? <div className="divide-y divide-surface-border">
            {visible.map((profile) => {
              const entry = saved.get(accountKey(profile));
              const draft = entry ?? { ...blank, id: profile.id, platform: profile.platform };
              return <div key={accountKey(profile)} className="flex items-start gap-3 py-2.5">
                <TraderSummary profile={profile} alias={entry?.alias} />
                <button type="button" className={button + " shrink-0"} onClick={() => open(draft)}>
                  {entry ? "管理" : "加入名单"}
                </button>
              </div>;
            })}
          </div> : <p className="py-4 text-xs text-slate-500">{research.isLoading ? "正在读取…" : "当前筛选没有候选"}</p>}
        </Card>
      ) : null}

      {view === "watch" ? (
        <Card dense>
          <div className="mb-2 flex gap-2">
            <button type="button" className={button} aria-pressed={!blocked} onClick={() => setBlocked(false)}>关注</button>
            <button type="button" className={button} aria-pressed={blocked} onClick={() => setBlocked(true)}>黑名单</button>
          </div>
          {entries.filter((entry) => (entry.status === "blocked") === blocked)
            .sort((a, b) => Number(b.pinned) - Number(a.pinned))
            .map((entry) => {
              const profile = profileById.get(accountKey(entry));
              return <div key={accountKey(entry)} className="flex items-start justify-between gap-3 border-b border-surface-border py-2.5">
                <div className="min-w-0">
                  {profile ? <TraderSummary profile={profile} alias={entry.alias} /> : (
                    <div className="break-all text-sm text-slate-200">{entry.alias || entry.id} · {platformName[entry.platform]} · 待采集</div>
                  )}
                  {entry.tags.length ? <div className="my-1 flex flex-wrap gap-1">{entry.tags.map((tag) => <Badge key={tag}>{tag}</Badge>)}</div> : null}
                  {entry.note ? <p className="break-words text-xs text-slate-400">{entry.note}</p> : null}
                </div>
                <button type="button" className={button + " shrink-0"} onClick={() => open(entry)}>管理</button>
              </div>;
            })}
          {!entries.some((entry) => (entry.status === "blocked") === blocked) ?
            <p className="py-4 text-xs text-slate-500">{blocked ? "暂无拉黑的账号" : "暂无关注的账号"}</p> : null}
        </Card>
      ) : null}

      {view === "activity" ? (
        <Card dense title="最近 24 小时">
          <label className="mb-2 flex items-center gap-1.5 text-xs text-slate-400">
            <input type="checkbox" checked={onlyWatched} onChange={(event) => setOnlyWatched(event.target.checked)} />只看我的关注
          </label>
          {activity.error ? <ErrorBox message={String(activity.error)} /> : null}
          <TraderEventList events={(activity.data?.events ?? []).filter((event) => !onlyWatched || event.followed)} linkRadar />
        </Card>
      ) : null}

      <Modal open={inspecting !== null} wide
        title={inspectedAccount ? traderName(inspectedAccount.id, inspectedEntry?.alias || inspectedProfile?.name) : "交易员详情"}
        subtitle={inspectedAccount ? platformName[inspectedAccount.platform] : undefined}
        onClose={() => setInspecting(null)}>
        {inspecting ? <div className="space-y-3">
          {inspectedProfile ? <TraderPnlChart key={inspecting} profile={inspectedProfile} /> : null}
          <Card dense title="账户与表现">
            {inspectedProfile ? <TraderDetails profile={inspectedProfile} /> : <p className="text-xs text-slate-400">等待采集账户资料</p>}
            {inspectedEntry?.note ? <p className="mt-2 break-words text-xs text-slate-400">{inspectedEntry.note}</p> : null}
          </Card>
          <Card dense title="最近 24 小时的公开动作">
            {activity.error ? <ErrorBox message={String(activity.error)} /> : activity.isLoading
              ? <p className="text-xs text-slate-400">正在读取…</p>
              : <TraderEventList events={inspectedActivity} linkRadar />}
          </Card>
        </div> : null}
      </Modal>
      <Modal open={edit !== null} title="管理交易员" onClose={() => setEdit(null)}>
        {edit ? <form onSubmit={submit} className="space-y-3 text-sm">
          <div className="grid gap-2 sm:grid-cols-[8rem_1fr]">
            <select className={control} aria-label="账号平台" value={edit.platform} disabled={fixedAccount}
              onChange={(event) => setEdit({ ...edit, platform: event.target.value as TraderPlatform })}>
              <option value="hl">Hyperliquid</option><option value="binance">币安</option>
            </select>
            <input className={control} required readOnly={fixedAccount} aria-label="交易员地址或组合 ID" placeholder="HL 地址 / 币安官方资料或组合链接"
              value={edit.id} onChange={(event) => setEdit({ ...edit, id: event.target.value })} />
          </div>
          <input className={control + " w-full"} aria-label="自定义名称" placeholder="自定义名称" maxLength={48}
            value={edit.alias} onChange={(event) => setEdit({ ...edit, alias: event.target.value })} />
          <input className={control + " w-full"} aria-label="标签" placeholder="标签，逗号分隔"
            value={edit.tags.join(",")} onChange={(event) => setEdit({ ...edit, tags: event.target.value.split(/[,，]/) })} />
          <textarea className={control + " w-full"} aria-label="备注" placeholder="备注" maxLength={200}
            value={edit.note} onChange={(event) => setEdit({ ...edit, note: event.target.value })} />
          <div className="flex flex-wrap items-center gap-3">
            <select className={control} aria-label="名单状态" value={edit.status}
              onChange={(event) => setEdit({ ...edit, status: event.target.value as TraderWatch["status"] })}>
              <option value="watch">关注</option><option value="blocked">拉黑</option>
            </select>
            <label className="flex items-center gap-1 text-xs text-slate-400">
              <input type="checkbox" checked={edit.pinned} onChange={(event) => setEdit({ ...edit, pinned: event.target.checked })} />置顶
            </label>
            <button type="submit" className={button} disabled={save.isPending}>保存</button>
            {saved.has(accountKey(edit)) ? <button type="button" className={button} disabled={save.isPending}
              onClick={() => save.mutate({ platform: edit.platform, id: edit.id, status: "remove" })}>移出名单</button> : null}
          </div>
          {save.error ? <ErrorBox message={String(save.error)} /> : null}
        </form> : null}
      </Modal>
    </div>
  );
}

function traderName(id: string, name?: string) {
  const label = name || id;
  return label === id && label.length > 16 ? `${label.slice(0, 6)}…${label.slice(-4)}` : label;
}

function OverviewStat({ label, value, detail }: { label: string; value: string; detail?: string }) {
  return <div className="min-w-0 rounded-lg border border-surface-border bg-surface-card px-2 py-2 sm:px-3">
    <dt className="min-h-8 text-xs text-slate-400 sm:min-h-0">{label}</dt>
    <dd className="mt-1 text-lg font-semibold tabular-nums text-slate-100">{value}</dd>
    {detail ? <dd className="mt-0.5 text-xs text-slate-400">{detail}</dd> : null}
  </div>;
}

function ProfileBadges({ profile }: { profile?: TraderProfile }) {
  return <>
    <Badge tone={profile?.classification === "已验证" ? "ok" : "muted"}>{profile?.classification ?? "待采集"}</Badge>
    {profile?.whale ? <Badge tone="accent">巨鲸</Badge> : null}
    {profile?.automation.length ? <Badge tone="warn">疑似自动化</Badge> : null}
  </>;
}

function PerformanceSnapshot({ profile, inline = false }: { profile?: TraderProfile; inline?: boolean }) {
  const window = profile?.windows?.[30];
  const useClosed = window?.net != null;
  const pnl = useClosed ? window.net : profile?.published?.[30]?.pnl;
  const label = useClosed ? "近 30 天平仓盈亏" : pnl != null ? "近 30 天平台盈亏" : "近 30 天盈亏";
  const sample = useClosed
    ? `${window.priced_trades} 笔${!window.complete || window.priced_trades !== window.trades ? " · 仅已覆盖记录" : ""}`
    : pnl != null ? "交易所公布" : "暂无可核对盈亏";
  return <div className={inline ? "flex flex-wrap items-baseline gap-x-2 gap-y-0.5 text-xs" : "space-y-1 text-xs"}>
    <div className="text-slate-400">{label}</div>
    {pnl != null ? <div className={`font-semibold tabular-nums ${inline ? "text-xs" : "text-sm"} ${retTone(pnl)}`}>
      {pnl > 0 ? "+" : pnl < 0 ? "−" : ""}{compactAmount(Math.abs(pnl))}
    </div> : null}
    <div className="text-slate-400">{sample}</div>
    {!inline && useClosed && window.drawdown != null ? <div className="text-slate-400">
      平仓回撤 <span className="tabular-nums text-slate-300">{compactAmount(window.drawdown)}</span>
    </div> : null}
  </div>;
}

function TraderSummary({ profile, alias }: { profile: TraderProfile; alias?: string }) {
  const [expanded, setExpanded] = useState(false);
  return (
    <details className="min-w-0 flex-1" onToggle={(event) => setExpanded(event.currentTarget.open)}>
      <summary className="cursor-pointer break-words text-sm text-slate-200">
        <span className="font-medium">{traderName(profile.id, alias || profile.name)}</span>
        <span className="ml-2 text-xs text-slate-400">{platformName[profile.platform]}</span>
        <span className="ml-2 inline-flex flex-wrap gap-1"><ProfileBadges profile={profile} /></span>
        <div className="mt-1 pl-3"><PerformanceSnapshot profile={profile} inline /></div>
      </summary>
      <div className="mt-2 space-y-2">
        {expanded ? <TraderPnlChart profile={profile} /> : null}
        <TraderDetails profile={profile} />
      </div>
    </details>
  );
}

function TraderDetails({ profile }: { profile: TraderProfile }) {
  const size = profile.platform === "hl" ? profile.gross_notional ?? profile.equity : profile.aum;
  return (
    <div className="space-y-1 text-xs text-slate-400">
      <div className="break-all font-mono">{profile.id}</div>
      {profile.updated_at ? <div>核对时间 {time(profile.updated_at)}</div> : null}
      {size != null ? <div>{profile.platform === "binance" ? "组合管理规模" : profile.gross_notional != null ? "合约总名义" : "账户权益"} {num(size, 0)} USD</div> : null}
      {profile.behavior_hints.map(({ label, days }) => <div key={label}>{label} · {days} 天</div>)}
      {profile.long_notional != null && profile.short_notional != null ?
        <div>当前仓位 · 多 {num(profile.long_notional, 0)} USD · 空 {num(profile.short_notional, 0)} USD</div> : null}
      {profile.action_coverage ? <div>动作覆盖 · {profile.action_coverage}</div> : null}
      {profile.review_reasons?.length ? <div className="space-y-0.5">
        <div className="text-slate-200">本次核对发现的问题</div>
        {profile.review_reasons.map((reason) => <div key={reason}>{reason}</div>)}
      </div> : null}
      {profile.admission ? <details className="border-t border-surface-border pt-1">
        <summary className="cursor-pointer text-slate-200">入选留档 · {time(profile.admission.selected_at)}</summary>
        {profile.admission.snapshot ? <div className="mt-1">
          <div>规则版本 {profile.admission.rules}</div>
          {([30, 90] as const).map((days) => {
            const metrics = profile.admission?.snapshot?.windows[days];
            return metrics ? <div key={days}>{days} 天 · 完整平仓 {metrics.trades} 笔 · 盈亏 {num(metrics.net)} USD</div> : null;
          })}
        </div> : <div className="mt-1">旧版仅保存入选时间，缺少当时的完整证据。</div>}
      </details> : null}
      {profile.visible_orders != null && profile.visible_orders > 0 ? <div>公开可见订单 {profile.visible_orders} 笔</div> : null}
      {([30, 90] as const).map((days) => {
        const window = profile.windows?.[days];
        const published = profile.published?.[days];
        return <div key={days} className="border-t border-surface-border pt-1">
          <div className="text-slate-200">{days} 天</div>
          {window ? <WindowDetails window={window} netLabel={profile.platform === "hl" ? "扣交易费后" : "公开平仓盈亏"} /> : null}
          {published ? <div>平台报告盈亏 {num(published.pnl)} · 回报率 {pct(published.roi)} · 最大回撤 {pct(published.max_drawdown)}</div> : null}
          {!window && !published ? <div>缺少该时段证据</div> : null}
        </div>;
      })}
      {profile.classification === "待观察" ? <div>历史已过初筛，等待入选后至少七天及十笔完整交易。</div> : null}
      {profile.platform === "binance" && (profile.windows?.[30] || profile.windows?.[90]) ?
        <div>平仓盈亏采用币安公开口径，未独立核对费用和逆势加仓。</div> : null}
      {profile.selected_at && profile.forward ? <div className="border-t border-surface-border pt-1">
        <div className="text-slate-200">入选后 · {time(profile.selected_at)}</div>
        <WindowDetails window={profile.forward} netLabel={profile.platform === "hl" ? "扣交易费后" : "公开平仓盈亏"} />
      </div> : null}
    </div>
  );
}

function WindowDetails({ window, netLabel }: { window: TradeWindow; netLabel: string }) {
  return <>
    <div>{window.complete ? "可核对窗口" : "覆盖不完整"} · 完整平仓 {window.trades} 笔 · {netLabel} {num(window.net)} · 已实现曲线回撤 {num(window.drawdown)}</div>
    <div>盈亏比 {num(window.profit_factor)} · 最大盈利贡献 {pct(window.largest_win_share, 1)} · 逆势加仓占比 {pct(window.adverse_add_share, 1)}</div>
    {window.top_profit_coin ? <div>盈利最集中在 {window.top_profit_coin.symbol} · 占总盈利 {pct(window.top_profit_coin.share, 1)}</div> : null}
  </>;
}
