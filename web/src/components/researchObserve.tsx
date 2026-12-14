import { useEffect, useRef, useState } from "react";
import { BinanceChartLink } from "../components/BinanceChartLink";
import { Badge, Card, Disclosure, ErrorBox, Loading, Metric, Modal, PageTabs, StatCell } from "../components/ui";
import {
  useResearch,
  useResearchDiagnostics,
  useResearchLifecycle,
  useResearchMicrostructure,
  useResearchMicrostructureAnalysis,
  useResearchMicrostructureHealth,
  useResearchSummary,
} from "../hooks/queries";
import {
  candidateBottomDistance,
  engineStageLabel,
  frameReasonLabel,
  funnelDecisionLabel,
  funnelStageLabel,
  num,
  pct,
  poolMembershipLabel,
  px,
  rejectLabel,
  retTone,
  shadowDecisionLabel,
  shadowPassed,
  strategyLabel,
  time,
  dur,
} from "../lib/format";
import {
  codeVersionOptions,
  configHashSchemaOptions,
  configVersionOptions,
  isLockedToRuntimeVersion,
  runtimeCodeVersion,
  runtimeConfigHash,
  runtimeConfigHashSchema,
  runtimeEmptyHint,
} from "../lib/researchScope";
import type {
  Candidate, FunnelEventRow, GroupMetric, MicrostructureFeatureStat,
  ResearchDiagnosticsResp,
  ResearchLifecycleResp, ResearchPeriodStats, ShadowExitVariant, ShadowExitVariantsState,
} from "../types";

const EXIT_SIM_STRATEGIES = new Set(["r45", "radar"]);

function usesExitSim(strategy: string): boolean {
  return EXIT_SIM_STRATEGIES.has(strategy);
}

function exitVariantLabel(name: string): string {
  const labels: Record<string, string> = {
    live: "函数试算",
    trail_px_atr: "现价ATR",
    w30_hs: "30m·3%",
    w30_atr: "30m·ATR",
    w60_hs: "60m·3%",
    w60_atr: "60m·ATR",
  };
  return labels[name] ?? name.replace(/^p/, "");
}

function exitVariants(row: Candidate): ShadowExitVariantsState | null {
  const raw = row.shadow_exit_variants_json;
  if (raw && typeof raw === "object") return raw as ShadowExitVariantsState;
  if (typeof raw === "string" && raw) {
    try {
      return JSON.parse(raw) as ShadowExitVariantsState;
    } catch {
      return null;
    }
  }
  return null;
}

const EXIT_PRIMARY_FALLBACKS = ["live", "w30_atr", "w30_hs", "w60_atr", "w60_hs"] as const;

function resolveExitPrimary(state: ShadowExitVariantsState | null): string | null {
  if (!state?.variants) return null;
  const preferred = state.primary || "live";
  if (state.variants[preferred]) return preferred;
  for (const name of EXIT_PRIMARY_FALLBACKS) {
    if (state.variants[name]) return name;
  }
  const keys = Object.keys(state.variants);
  return keys[0] ?? null;
}

type AnalysisView = "candidates" | "quality";

export function ResearchObservePanel() {
  const [strategy, setStrategy] = useState("r45");
  const [configHash, setConfigHash] = useState("");
  const [configHashSchema, setConfigHashSchema] = useState("");
  const [codeVersion, setCodeVersion] = useState("");
  const [timeRangeDays, setTimeRangeDays] = useState(0);
  const [activeTab, setActiveTab] = useState<AnalysisView>("candidates");
  const [reject, setReject] = useState<string | undefined>(undefined);
  const [microCandidateId, setMicroCandidateId] = useState<string | undefined>(undefined);
  const [microDiscoveryId, setMicroDiscoveryId] = useState<string | undefined>(undefined);
  const [lifecycleCandidateId, setLifecycleCandidateId] = useState<string | undefined>(undefined);
  const [lifecycleDiscoveryId, setLifecycleDiscoveryId] = useState<string | undefined>(undefined);
  const detailRef = useRef<HTMLDivElement>(null);
  const scope = {
    strategy,
    configHash: configHash || undefined,
    configHashSchema: configHashSchema || undefined,
    codeVersion: codeVersion || undefined,
    timeRangeDays: timeRangeDays > 0 ? timeRangeDays : undefined,
  };
  const summary = useResearchSummary(scope);
  const diagnostics = useResearchDiagnostics(scope);
  const microHealth = useResearchMicrostructureHealth(activeTab === "quality");
  const autoScopedRef = useRef({
    configHash: "", configHashSchema: "", codeVersion: "",
  });
  const preferAutoScope = useRef(true);
  const runtimeVersions = summary.data?.runtime_versions;
  useEffect(() => {
    if (!preferAutoScope.current) return;
    if (!runtimeVersions?.by_strategy || runtimeVersions.authoritative === false) return;
    const nextCfg = runtimeConfigHash(runtimeVersions, strategy);
    const nextSchema = runtimeConfigHashSchema(runtimeVersions);
    const nextCode = runtimeCodeVersion(runtimeVersions);
    const previousAuto = autoScopedRef.current;
    if (nextCfg) {
      setConfigHash((prev) => {
        if (!prev || prev === previousAuto.configHash) return nextCfg;
        return prev;
      });
    }
    if (nextSchema) {
      setConfigHashSchema((prev) => {
        if (!prev || prev === previousAuto.configHashSchema) return nextSchema;
        return prev;
      });
    }
    if (nextCode) {
      setCodeVersion((prev) => {
        if (!prev || prev === previousAuto.codeVersion) return nextCode;
        return prev;
      });
    }
    autoScopedRef.current = {
      configHash: nextCfg, configHashSchema: nextSchema, codeVersion: nextCode,
    };
  }, [
    strategy, runtimeVersions, setConfigHash, setConfigHashSchema, setCodeVersion,
  ]);

  const microAnalysis = useResearchMicrostructureAnalysis(scope, activeTab === "quality");
  const list = useResearch(300, reject, scope, activeTab === "candidates");
  const exitSim = usesExitSim(strategy);
  const microFrames = useResearchMicrostructure(microCandidateId, microDiscoveryId);
  const lifecycle = useResearchLifecycle(lifecycleCandidateId, lifecycleDiscoveryId);

  if (summary.isLoading) return <Loading />;
  if (summary.error) return <ErrorBox message={String(summary.error)} />;

  const s = summary.data!;
  const mixedConfigVersions = !configHash && (s.by_config?.length ?? 0) > 1;
  const mixedConfigSchemas =
    !configHashSchema && (s.by_config_hash_schema?.length ?? 0) > 1;
  const mixedCodeVersions = !codeVersion && (s.by_code_version?.length ?? 0) > 1;
  const mixedVersions =
    mixedConfigVersions || mixedConfigSchemas || mixedCodeVersions
    || Boolean(s.inference_blocked);
  const evaluable = s.overall.evaluable ?? 0;
  const runtimeWarning = s.runtime_versions?.authoritative === false
    ? "主进程版本不可用，未自动锁定当前运行。"
    : !isLockedToRuntimeVersion(configHash, codeVersion, s.runtime_versions, strategy) && (configHash || codeVersion)
      ? "当前选择的是历史或手动筛选版本。"
      : "";
  const scopeWarning = mixedVersions ? "当前范围混合版本，汇总对照暂停。" : runtimeWarning;
  const microOverall = microAnalysis.data?.overall;
  const actualCoverage = microAnalysis.data?.coverage?.find(
    (item) => item.pool_membership === "actual",
  );
  const shadowCoverage = microAnalysis.data?.coverage?.find(
    (item) => item.pool_membership === "shadow_only",
  );

  const pickReject = (key: string | undefined) => {
    setReject(key);
    if (key) {
      requestAnimationFrame(() => {
        detailRef.current?.scrollIntoView({ behavior: "smooth", block: "start" });
      });
    }
  };

  return (
    <div className="space-y-3">
      <PageTabs<AnalysisView>
        dense
        active={activeTab}
        onChange={setActiveTab}
        tabs={[
          { id: "candidates", label: "候选与拒因" },
          { id: "quality", label: "数据质量" },
        ]}
      />

      <Card dense title="观测范围">
        <div className="grid gap-2 sm:grid-cols-2">
          <ScopeSelect
            label="策略"
            value={strategy}
            options={[
              ["r45", "R45"], ["radar", "雷达"], ["all", "全部"],
            ]}
            onChange={(value) => {
              preferAutoScope.current = true;
              setStrategy(value); setConfigHash(""); setConfigHashSchema(""); setCodeVersion("");
              setReject(undefined); setMicroCandidateId(undefined); setMicroDiscoveryId(undefined);
              setLifecycleCandidateId(undefined); setLifecycleDiscoveryId(undefined);
            }}
          />
          <ScopeSelect
            label="时间范围"
            value={String(timeRangeDays)}
            options={[
              ["0", "全部时间"], ["1", "最近24小时"],
              ["7", "最近7天"], ["30", "最近30天"],
            ]}
            onChange={(value) => { setTimeRangeDays(Number(value)); setReject(undefined); }}
          />
        </div>
        <div className="mt-2">
          <Disclosure title={`版本筛选 · ${configHash.replace(/^__/, "") || "全部配置"} / ${codeVersion.replace(/^__/, "") || "全部代码"}`}>
            <div className="grid gap-2 sm:grid-cols-3">
              <ScopeSelect
                label="配置版本"
                value={configHash}
                options={configVersionOptions(s.by_config, s.runtime_versions, strategy)}
                onChange={(value) => {
                  preferAutoScope.current = false;
                  setConfigHash(value); setReject(undefined);
                }}
              />
              <ScopeSelect
                label="配置口径"
                value={configHashSchema}
                options={configHashSchemaOptions(
                  s.by_config_hash_schema, s.runtime_versions,
                )}
                onChange={(value) => {
                  preferAutoScope.current = false;
                  setConfigHashSchema(value); setReject(undefined);
                }}
              />
              <ScopeSelect
                label="代码版本"
                value={codeVersion}
                options={codeVersionOptions(s.by_code_version, s.runtime_versions)}
                onChange={(value) => {
                  preferAutoScope.current = false;
                  setCodeVersion(value); setReject(undefined);
                }}
              />
            </div>
          </Disclosure>
        </div>
      </Card>

      {scopeWarning ? <p className="text-xs text-status-warn">{scopeWarning}</p> : null}
      {(s.warnings ?? []).length ? <ErrorBox message={s.warnings!.join("；")} /> : null}
      {activeTab === "candidates" && s.overall.total === 0 ? (
        <p className="text-xs text-slate-400">
          {runtimeEmptyHint(configHash, codeVersion, s.runtime_versions, strategy, 0) || s.note || "当前筛选范围没有候选。"}
        </p>
      ) : null}
      {activeTab === "candidates" && !mixedVersions && evaluable < 20 ? (
        <p className="text-xs text-slate-500">完成 1 小时观察的样本 {evaluable}/20，仅供复盘。</p>
      ) : null}

      {activeTab === "candidates" ? (
        <div className="space-y-3 pt-1">
          {!mixedVersions ? (
            <div className="grid grid-cols-2 gap-2 md:grid-cols-4">
              <Metric dense label="候选" value={s.overall.total} />
              <Metric dense label={strategy === "radar" ? "纳入雷达" : "发出信号"}
                value={(strategy === "radar" ? s.overall.admitted : s.overall.signal_emitted) ?? 0} />
              <Metric dense label="成交" value={diagnostics.data?.current.filled_count ?? "—"} />
              <Metric dense label="被拦" value={s.overall.rejected} tone="text-status-warn" />
            </div>
          ) : null}

          <Card dense title="入场漏斗">
            {mixedVersions ? <p className="text-xs text-slate-400">选定单一版本后查看漏斗。</p> : (
              <OrderedFunnel rows={diagnostics.data?.funnel ?? s.funnel ?? []} />
            )}
            {(s.funnel_unlinked_count ?? 0) > 0 ? (
              <div className="mt-3 text-xs text-status-warn">
                已从策略漏斗隔离 {s.funnel_unlinked_count} 条无法关联候选的 OMS/历史事件。
              </div>
            ) : null}
            {(diagnostics.data?.unlinked_events ?? []).length > 0 ? (
              <div className="mt-4 border-t border-surface-border/60 pt-3">
                <div className="mb-2 text-xs text-slate-500">最近无法关联候选的事件（可按 discovery_id 走查）</div>
                <div className="space-y-1.5">
                  {(diagnostics.data?.unlinked_events ?? []).slice(0, 6).map((event) => (
                    <button
                      key={event.id}
                      type="button"
                      disabled={!event.discovery_id && !event.candidate_id}
                      onClick={() => {
                        setLifecycleCandidateId(event.discovery_id ? undefined : event.candidate_id);
                        setLifecycleDiscoveryId(event.discovery_id || undefined);
                      }}
                      className="grid w-full grid-cols-[90px_1fr_90px] gap-2 rounded border border-surface-border px-2 py-1.5 text-left text-xs hover:bg-surface-border/20 disabled:cursor-default"
                    >
                      <span className="font-mono text-slate-400">{event.symbol?.replace("/USDT:USDT", "")}</span>
                      <span className="text-slate-300">
                        {funnelStageLabel(event.stage)} · {funnelDecisionLabel(event.decision)}
                        {event.reason ? ` · ${rejectLabel(event.reason)}` : ""}
                      </span>
                      <span className="text-right text-slate-600">{time(event.created_ts)}</span>
                    </button>
                  ))}
                </div>
              </div>
            ) : null}
          </Card>

          <Card
            dense
            title={exitSim ? "按拒因分组（路径）" : "终态候选前向表现"}
            subtitle={mixedVersions ? "混合版本已暂停推断" : reject ? undefined : "点一行筛明细"}
          >
            {mixedVersions ? (
              <div className="py-6 text-center text-xs text-status-warn">请先在上方选定单一配置版本和代码版本。</div>
            ) : exitSim ? (
              <RejectMfeTable rows={s.by_reject} active={reject} onPick={pickReject} />
            ) : (
              <GroupTable rows={s.by_reject} active={reject} onPick={pickReject} winThresh={s.overall.win_threshold_1h} />
            )}
          </Card>

          <div ref={detailRef}>
            <Card
              dense
              title="候选明细"
              subtitle={reject ? `已筛：${rejectLabel(reject)}` : undefined}
            >
              {list.isLoading ? (
                <Loading />
              ) : list.error ? (
                <ErrorBox message={`候选列表加载失败：${String(list.error)}`} />
              ) : (
                <DetailTable
                  rows={list.data?.items ?? []}
                  total={list.data?.total ?? 0}
                  selectedCandidateId={microCandidateId}
                  selectedLifecycleId={lifecycleCandidateId || lifecycleDiscoveryId}
                  onMicro={(candidateId, discoveryId) => {
                    setMicroCandidateId(candidateId);
                    setMicroDiscoveryId(candidateId ? discoveryId : undefined);
                  }}
                  onLifecycle={(candidateId, discoveryId) => {
                    const selectedId = discoveryId || candidateId;
                    const currentId = lifecycleDiscoveryId || lifecycleCandidateId;
                    if (selectedId && selectedId === currentId) {
                      setLifecycleCandidateId(undefined);
                      setLifecycleDiscoveryId(undefined);
                    } else {
                      setLifecycleCandidateId(discoveryId ? undefined : candidateId);
                      setLifecycleDiscoveryId(discoveryId);
                    }
                  }}
                  strategy={strategy}
                />
              )}
            </Card>
          </div>

          {lifecycleCandidateId || lifecycleDiscoveryId ? (
            <Modal
              open
              wide
              title="完整链路"
              subtitle={[
                lifecycleCandidateId ? `candidate_id=${lifecycleCandidateId}` : "",
                lifecycleDiscoveryId ? `discovery_id=${lifecycleDiscoveryId}` : "",
              ].filter(Boolean).join(" · ")}
              onClose={() => {
                setLifecycleCandidateId(undefined);
                setLifecycleDiscoveryId(undefined);
              }}
            >
              <LifecyclePanel
                data={lifecycle.data}
                loading={lifecycle.isLoading}
                error={lifecycle.error ? String(lifecycle.error) : undefined}
              />
            </Modal>
          ) : null}

          {microCandidateId ? (
            <Modal
              open
              wide
              title="候选阶段微观快照"
              subtitle={`${microCandidateId}${microDiscoveryId ? ` · discovery_id=${microDiscoveryId}` : ""} · 最新在前，最多500条`}
              onClose={() => {
                setMicroCandidateId(undefined);
                setMicroDiscoveryId(undefined);
              }}
            >
              {microFrames.isLoading ? (
                <Loading />
              ) : microFrames.error ? (
                <ErrorBox message={String(microFrames.error)} />
              ) : (
                <MicrostructureTable rows={microFrames.data?.items ?? []} />
              )}
            </Modal>
          ) : null}


        </div>
      ) : (
        <div className="space-y-3 pt-1">
          <ResearchHealthCard data={diagnostics.data} loading={diagnostics.isLoading}
            error={diagnostics.error ? String(diagnostics.error) : undefined} />
          {s.overall.total === 0 && diagnostics.data ? <EmptyDiagnosisCard data={diagnostics.data} /> : null}
          {!mixedVersions && diagnostics.data?.previous ? (
            <PeriodComparison current={diagnostics.data.current} previous={diagnostics.data.previous} rangeDays={timeRangeDays} />
          ) : null}
          <Card dense title="采集运行状态">
            {microHealth.error ? (
              <ErrorBox message={`微观健康快照失败：${String(microHealth.error)}`} />
            ) : (
              <>
                {(() => {
                  const h = microHealth.data?.health ?? {};
                  return (
                    <div className="grid gap-2 sm:grid-cols-2 lg:grid-cols-4">
                      <StatCell label="采集开关" value={h.enabled ? "已开启" : "未开启"} tone={h.enabled ? "text-status-ok" : undefined} />
                      <StatCell label="观察币" value={h.observed_symbol_count ?? 0} />
                      <StatCell label="实盘/影子" value={`${h.actual_symbol_count ?? 0}/${h.shadow_only_symbol_count ?? 0}`} />
                      <StatCell label="300秒有效" value={h.valid_symbol_count ?? 0} />
                      <StatCell label="累计微观帧" value={h.frames_written ?? 0} />
                      <StatCell label="数据库" value={`${num(microHealth.data?.database_mib, 1)} MiB`} />
                      <StatCell
                        label="写队列"
                        value={`${microHealth.data?.writer?.queue_depth ?? 0}/${microHealth.data?.writer?.queue_capacity ?? 0}`}
                      />
                      <StatCell
                        label="丢弃/失败"
                        value={`${microHealth.data?.writer?.dropped ?? 0}/${microHealth.data?.writer?.write_failures ?? 0}`}
                        tone={(microHealth.data?.writer?.dropped || microHealth.data?.writer?.write_failures) ? "text-status-warn" : undefined}
                      />
                    </div>
                  );
                })()}
                {microHealth.data?.health.periodic_persistence_paused || microHealth.data?.health.all_persistence_paused || microHealth.data?.health.last_error ? (
                  <div className="mt-3 text-xs text-status-warn">
                    {microHealth.data.health.all_pause_reason || microHealth.data.health.periodic_pause_reason || microHealth.data.health.last_error}
                  </div>
                ) : null}
                {microHealth.data?.writer?.emergency_pause_reason || microHealth.data?.writer?.last_error ? (
                  <div className="mt-2 text-xs text-status-warn">
                    {microHealth.data.writer.emergency_pause_reason || microHealth.data.writer.last_error}
                  </div>
                ) : null}
              </>
            )}
          </Card>

          <Card dense title="微观特征有效性">
            {microAnalysis.isLoading ? (
              <Loading />
            ) : microAnalysis.error || microAnalysis.data?.error ? (
              <ErrorBox message={String(microAnalysis.error || microAnalysis.data?.error)} />
            ) : (
              <>
                <div className="grid gap-2 sm:grid-cols-2 lg:grid-cols-5">
                  <StatCell
                    label="有效/去重决策帧"
                    value={`${microOverall?.valid_frame_count ?? 0}/${microOverall?.deduplicated_frame_count ?? 0}`}
                  />
                  <StatCell label="关联候选" value={microOverall?.candidate_count ?? 0} />
                  <StatCell
                    label="实际池周期有效率"
                    value={`${pct(actualCoverage?.periodic_valid_rate, 0)} · n=${actualCoverage?.periodic_count ?? 0}`}
                  />
                  <StatCell
                    label="影子池周期有效率"
                    value={`${pct(shadowCoverage?.periodic_valid_rate, 0)} · n=${shadowCoverage?.periodic_count ?? 0}`}
                  />
                  <StatCell
                    label="特征版本"
                    value={Object.keys(microOverall?.feature_versions ?? {}).join(" / ") || "—"}
                  />
                </div>
                <div className="mt-3 text-[10px] text-slate-600">
                  只比较采集覆盖与数据质量，按所选时间范围、最近最多
                  {microAnalysis.data?.coverage_scope.row_limit ?? 10_000} 帧统计；不代表两组交易收益。
                </div>
                {microOverall?.source_rows_truncated || microAnalysis.data?.coverage_scope.source_rows_truncated ? (
                  <div className="mt-2 text-xs text-status-warn">数据达到接口扫描上限；当前结果是最近有限窗口，不是全历史。</div>
                ) : null}
                {mixedVersions ? (
                  <div className="py-6 text-center text-xs text-status-warn">
                    当前候选混合配置或代码版本；请在上方选定单一版本。
                  </div>
                ) : (microAnalysis.data?.features ?? []).length === 0 ? (
                  <div className="py-6 text-center text-xs text-slate-500">暂无可关联的有效微观帧与完整1h标签</div>
                ) : (
                  <MicrostructureAnalysisTable rows={(microAnalysis.data?.features ?? []).slice(0, 24)} />
                )}
              </>
            )}
          </Card>
        </div>
      )}
    </div>
  );
}

function ageLabel(value?: number | null): string {
  if (value == null) return "—";
  if (value < 60) return `${value.toFixed(value < 10 ? 1 : 0)}秒`;
  if (value < 3600) return `${(value / 60).toFixed(1)}分`;
  return `${(value / 3600).toFixed(1)}时`;
}

function ResearchHealthCard({
  data,
  loading,
  error,
}: {
  data?: ResearchDiagnosticsResp;
  loading: boolean;
  error?: string;
}) {
  if (loading) return <Card dense title="链路健康"><Loading /></Card>;
  if (error || !data?.ok) {
    return <Card dense title="链路健康"><ErrorBox message={error || data?.error || "诊断接口不可用"} /></Card>;
  }
  const runtime = data.runtime ?? {};
  const writer = runtime.research_writer ?? {};
  const freshness = runtime.data_freshness ?? {};
  const oms = runtime.oms ?? {};
  const activity = data.last_activity ?? {};
  const nowS = Date.now() / 1000;
  const activityAge = (value?: number | null) => value ? ageLabel(Math.max(0, nowS - value)) : "—";
  const writerUnhealthy = Boolean(
    writer.emergency_write_paused || writer.dropped || writer.write_failures,
  );
  return (
    <Card dense title="链路健康">
      <div className="grid grid-cols-2 gap-1.5 sm:grid-cols-4 xl:grid-cols-7">
        <StatCell
          label="主事件循环心跳"
          value={data.cockpit.stale ? `过期 ${ageLabel(data.cockpit.age_sec)}` : ageLabel(data.cockpit.age_sec)}
          tone={data.cockpit.stale ? "text-status-bad" : "text-status-ok"}
        />
        <StatCell
          label="交易就绪门"
          value={runtime.startup_ready ? "READY" : "NOT READY"}
          tone={runtime.startup_ready ? "text-status-ok" : "text-status-bad"}
        />
        <StatCell
          label="人工准入"
          value={runtime.manual_entry_paused ? "人工暂停" : "允许开仓"}
          tone={runtime.manual_entry_paused ? "text-status-warn" : "text-status-ok"}
        />
        <StatCell
          label="Radar/最老引擎"
          value={`${ageLabel(freshness.radar_age_sec)} / ${ageLabel(freshness.engine_oldest_age_sec)}`}
          tone={(freshness.radar_age_sec ?? 0) > 20 ? "text-status-bad" : undefined}
        />
        <StatCell
          label="研究写队列"
          value={`${writer.queue_depth ?? 0}/${writer.queue_capacity ?? 0}`}
          tone={writerUnhealthy ? "text-status-warn" : "text-status-ok"}
        />
        <StatCell
          label="丢弃/写失败"
          value={`${writer.dropped ?? 0}/${writer.write_failures ?? 0}`}
          tone={writerUnhealthy ? "text-status-bad" : undefined}
        />
        <StatCell label="最后候选" value={activityAge(activity.last_candidate_ts_s)} />
        <StatCell label="最后信号" value={activityAge(activity.last_signal_emitted_ts_s)} />
        <StatCell label="最后提交订单" value={activityAge(activity.last_order_submitted_ts_s)} />
        <StatCell label="最后成交" value={activityAge(activity.last_filled_ts_s)} />
        <StatCell
          label="OMS 阻断/审计"
          value={`${oms.unresolved ?? 0}/${oms.audit_unresolved ?? 0}`}
          tone={
            (oms.unresolved || oms.active_blocker_count || oms.audit_unresolved)
              ? "text-status-warn"
              : "text-status-ok"
          }
        />
        <StatCell
          label="订单流状态"
          value={oms.stream_state || (oms.stream_connected ? "active" : "waiting_first_event")}
          tone={oms.stream_state === "error" ? "text-status-bad" : undefined}
        />
        <StatCell
          label="OMS事件/对账"
          value={`${ageLabel(oms.last_event_age_sec)} / ${ageLabel(oms.last_reconcile_age_sec)}`}
          tone={oms.last_reconcile_ok === false ? "text-status-bad" : undefined}
        />
      </div>
      {writer.last_error || writer.emergency_pause_reason || oms.last_reconcile_ok === false ? (
        <div className="mt-3 text-xs text-status-warn">
          {writer.emergency_pause_reason || writer.last_error || "OMS 最近一次对账失败"}
        </div>
      ) : null}
    </Card>
  );
}

const DIAGNOSIS_LABELS: Record<string, string> = {
  research_database_missing: "研究数据库不存在：研究分析可能未启用或尚未完成首次写入。",
  main_heartbeat_stale: "主事件循环心跳过期：先处理进程冻结，当前 0 候选不能解释为市场无机会。",
  startup_not_ready: "交易就绪门未通过：保护性风控仍可运行，但新增风险被关闭。",
  research_writer_paused: "研究写入已暂停：内存里可能有检测结果，但不会进入数据库。",
  research_writer_dropped: "研究写队列出现丢弃：页面统计可能少于真实检测数量。",
  research_writer_failed: "研究写库失败：候选或漏斗事件可能没有落库。",
  scope_filters_hide_records: "数据库有该策略历史记录，但被当前时间、配置或代码版本筛选隐藏。",
  events_without_candidates: "检测或漏斗事件已经产生，但尚未形成候选；请看下方漏斗断点和未关联事件。",
  no_detection_in_scope: "服务与写库未报告异常，但当前范围没有检测事件，属于“未触发检测/未进池”。",
};

function EmptyDiagnosisCard({ data }: { data: ResearchDiagnosticsResp }) {
  const items = data.diagnosis ?? [];
  return (
    <Card dense title="为什么是 0 候选">
      {items.length ? (
        <div className="space-y-2">
          {items.map((item) => (
            <div key={item} className="rounded-lg border border-status-warn/30 bg-status-warn/[0.05] px-3 py-2 text-sm text-slate-300">
              {DIAGNOSIS_LABELS[item] ?? item}
            </div>
          ))}
        </div>
      ) : (
        <div className="text-sm text-slate-500">
          暂无明确异常。更像「筛选后无样本」或「门槛下暂无事件」，不是页面坏了。
        </div>
      )}
    </Card>
  );
}

function PeriodComparison({
  current,
  previous,
  rangeDays,
}: {
  current: ResearchPeriodStats;
  previous: ResearchPeriodStats;
  rangeDays: number;
}) {
  const delta = (a: number, b: number) => {
    const value = a - b;
    return `${value >= 0 ? "+" : ""}${value}`;
  };
  const rows = [
    ["候选", current.candidate_count, previous.candidate_count],
    ["信号", current.signal_emitted_count, previous.signal_emitted_count],
    ["订单提交", current.order_submitted_count, previous.order_submitted_count],
    ["成交", current.filled_count, previous.filled_count],
    ["被拦", current.rejected_count, previous.rejected_count],
  ] as const;
  return (
    <Card dense title={rangeDays ? `相邻周期 · ${rangeDays}天` : "相邻周期对比"}>
      <div className="grid gap-2 sm:grid-cols-2 lg:grid-cols-5">
        {rows.map(([label, now, before]) => (
          <div key={label} className="rounded-lg border border-surface-border px-3 py-2">
            <div className="text-xs text-slate-500">{label}</div>
            <div className="mt-1 font-mono text-slate-200">
              {now} <span className="text-xs text-slate-600">前期 {before}</span>
            </div>
            <div className={`text-xs ${now - before < 0 ? "text-status-warn" : "text-status-ok"}`}>
              {delta(now, before)}
            </div>
          </div>
        ))}
      </div>
      <div className="mt-3 grid gap-3 md:grid-cols-2">
        <RejectList title="当前拒因 Top3" rows={current.top_rejects} />
        <RejectList title="前期拒因 Top3" rows={previous.top_rejects} />
      </div>
    </Card>
  );
}

function RejectList({ title, rows }: { title: string; rows: { reason: string; n: number }[] }) {
  return (
    <div className="rounded-lg border border-surface-border px-3 py-2 text-xs">
      <div className="mb-1 text-slate-500">{title}</div>
      {rows.length ? rows.map((row) => (
        <div key={row.reason} className="flex justify-between py-0.5 text-slate-300">
          <span>{rejectLabel(row.reason)}</span><span className="font-mono">{row.n}</span>
        </div>
      )) : <span className="text-slate-600">暂无拒绝</span>}
    </div>
  );
}

const R45_FUNNEL_ORDER = [
  "pool_entered", "engine_started",
  "left_score", "left_foot", "shadow_pre_left", "shadow_impact_A",
  "volume_shrink", "buy_ratio",
  "shadow_trap", "live_abs_b_gate", "shadow_b_gate",
  "right_foot", "max_bounce", "confirm_hold", "confirmed",
  "candidate_recorded", "signal_emitted",
  "portfolio_risk", "executor_risk", "liquidity", "order_intent",
  "order_submitted", "order_acked", "order_filled", "execution",
  "position_opened", "episode_reset",
];

function OrderedFunnel({
  rows,
}: {
  rows: Array<{ stage: string; decision: string; n: number; last_event_ts_s?: number | null }>;
}) {
  const groups = new Map<string, { total: number; passed: number; rejected: number; decisions: string[] }>();
  rows.forEach((row) => {
    const group = groups.get(row.stage) ?? { total: 0, passed: 0, rejected: 0, decisions: [] };
    group.total += row.n;
    if (["passed", "filled", "opened", "submitting", "observed", "armed"].includes(row.decision)) group.passed += row.n;
    if (["rejected", "failed", "expired"].includes(row.decision)) group.rejected += row.n;
    group.decisions.push(`${funnelDecisionLabel(row.decision)} ${row.n}`);
    groups.set(row.stage, group);
  });
  const preferred = R45_FUNNEL_ORDER;
  const stages = [
    ...preferred.filter((stage) => groups.has(stage)),
    ...Array.from(groups.keys()).filter((stage) => !preferred.includes(stage)),
  ];
  if (!stages.length) return <div className="py-6 text-center text-sm text-slate-500">当前范围暂无漏斗事件</div>;
  return (
    <div className="overflow-x-auto">
      <div className="flex min-w-max items-stretch gap-2 pb-2">
        {stages.map((stage, index) => {
          const group = groups.get(stage)!;
          const rejectRate = group.total ? group.rejected / group.total : 0;
          return (
            <div key={stage} className="flex items-center gap-2">
              <div className="w-40 rounded-lg border border-surface-border px-3 py-2">
                <div className="truncate text-xs text-slate-400" title={stage}>{funnelStageLabel(stage)}</div>
                <div className="mt-1 font-mono text-lg text-slate-200">{group.total}</div>
                <div className="text-[10px] text-slate-600">{group.decisions.join(" · ")}</div>
                {group.rejected ? (
                  <div className="mt-1 text-[10px] text-status-warn">拒绝 {pct(rejectRate, 0)}</div>
                ) : null}
              </div>
              {index < stages.length - 1 ? <span className="text-slate-700">→</span> : null}
            </div>
          );
        })}
      </div>
      <div className="text-[10px] text-slate-600">
        数量为事件数，不强行把重置、重试和旁路事件当作唯一候选转化率；点候选“链路”查看单 episode 真正顺序。
      </div>
    </div>
  );
}

const CONTEXT_LABELS: Record<string, string> = {
  bid_price: "Bid",
  ask_price: "Ask",
  last_price: "Last",
  spread_ratio: "价差",
  spread_threshold_ratio: "价差门槛",
  quote_volume_24h_usdt: "24h成交额",
  quote_volume_threshold_usdt: "成交额门槛",
  price_source: "行情来源",
  query_duration_ms: "查询耗时ms",
  query_error: "查询异常",
  intent_id: "OMS Intent",
  fill_price: "成交价",
  filled_amount: "成交数量",
};

function contextValue(key: string, value: unknown): string {
  if (value == null) return "—";
  if (key.endsWith("_ratio") && typeof value === "number") return pct(value, 3);
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
}

function LifecyclePanel({
  data,
  loading,
  error,
}: {
  data?: ResearchLifecycleResp;
  loading: boolean;
  error?: string;
}) {
  if (loading) return <Loading />;
  if (error || !data?.ok) {
    return <ErrorBox message={error || data?.error || "链路加载失败"} />;
  }
  let previousTs: number | null = null;
  return (
    <div className="space-y-2">
      {(data.events ?? []).map((event: FunnelEventRow, index: number) => {
        const eventTs = event.event_ts_s ?? event.created_ts_s ?? event.created_ts ?? 0;
        const duration = previousTs && eventTs ? Math.max(0, eventTs - previousTs) : null;
        previousTs = eventTs || previousTs;
        const context = event.context ?? {};
        return (
          <div key={event.id ?? `${event.stage}:${index}`} className="grid gap-2 rounded-lg border border-surface-border px-3 py-2 md:grid-cols-[145px_150px_1fr]">
            <div>
              <div className="text-xs text-slate-500">{time(eventTs)}</div>
              <div className="font-mono text-[10px] text-slate-700">{duration == null ? "起点" : `+${duration.toFixed(3)}s`}</div>
            </div>
            <div>
              <div className="text-sm text-slate-200" title={event.stage}>{funnelStageLabel(event.stage)}</div>
              <Badge tone={["rejected", "failed", "expired"].includes(event.decision) ? "warn" : "ok"}>
                {funnelDecisionLabel(event.decision)}
              </Badge>
            </div>
            <div className="text-xs">
              {event.reason ? <div className="mb-1 text-status-warn">{rejectLabel(event.reason)}</div> : null}
              {Object.keys(context).length ? (
                <div className="flex flex-wrap gap-x-3 gap-y-1 text-slate-400">
                  {Object.entries(context).map(([key, value]) => (
                    <span key={key} title={key}>
                      <span className="text-slate-600">{CONTEXT_LABELS[key] ?? key}:</span>{" "}
                      <span className="font-mono">{contextValue(key, value)}</span>
                    </span>
                  ))}
                </div>
              ) : <span className="text-slate-700">无附加证据</span>}
            </div>
          </div>
        );
      })}
      {(data.events ?? []).length === 0 ? (
        <div className="py-6 text-center text-sm text-slate-500">该 ID 没有可关联的漏斗事件</div>
      ) : null}
    </div>
  );
}

function ScopeSelect({
  label, value, options, onChange,
}: {
  label: string;
  value: string;
  options: string[][];
  onChange: (value: string) => void;
}) {
  return (
    <label className="space-y-1 text-xs text-slate-500">
      <span>{label}</span>
      <select
        value={value}
        onChange={(event) => onChange(event.target.value)}
        className="w-full rounded-lg border border-surface-border bg-surface px-3 py-2 text-sm text-slate-200"
      >
        {options.map(([optionValue, optionLabel]) => (
          <option key={optionValue || "all"} value={optionValue}>{optionLabel}</option>
        ))}
      </select>
    </label>
  );
}

function tone(rate: number | null): "bad" | "warn" | "ok" | "muted" {
  if (rate === null) return "muted";
  if (rate >= 0.5) return "bad";
  if (rate >= 0.3) return "warn";
  return "ok";
}

function RejectMfeTable({
  rows,
  active,
  onPick,
}: {
  rows: GroupMetric[];
  active?: string;
  onPick: (k: string | undefined) => void;
}) {
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[640px] text-left text-sm">
        <thead className="text-xs text-slate-500">
          <tr className="border-b border-surface-border">
            <th className="pb-2 pr-3">拒因 / 分组</th>
            <th className="pb-2 pr-3">样本</th>
            <th className="pb-2 pr-3">MFE / MAE</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => {
            const picked = active === r.key;
            const isPassBucket = r.key === "(taken/无拒因)" || r.key === "(passed/无拒因)" || r.key === "(admitted/无拒因)";
            const selectable = !isPassBucket;
            return (
              <tr
                key={r.key}
                onClick={() => selectable && onPick(picked ? undefined : r.key)}
                className={`border-b border-surface-border/60 ${
                  selectable ? "cursor-pointer hover:bg-surface-border/30" : ""
                } ${picked ? "bg-accent/[0.06]" : ""}`}
              >
                <td className="py-3 pr-3 font-medium text-slate-200">{rejectLabel(r.key)}</td>
                <td className="py-3 pr-3 font-mono text-slate-300">{r.count}</td>
                <td className="py-3 pr-3 font-mono text-xs text-slate-400">
                  {pct(r.avg_mfe)} / {pct(r.avg_mae)}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function GroupTable({
  rows,
  active,
  onPick,
  winThresh,
}: {
  rows: GroupMetric[];
  active?: string;
  onPick: (k: string | undefined) => void;
  winThresh: number;
}) {
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[1080px] text-left text-sm">
        <thead className="text-xs text-slate-500">
          <tr className="border-b border-surface-border">
            <th className="pb-2 pr-3">拒因 / 分组</th>
            <th className="pb-2 pr-3">样本</th>
            <th className="pb-2 pr-3">可评估</th>
            <th className="pb-2 pr-3">平均1h / 95%CI</th>
            <th className="pb-2 pr-3">平均5m</th>
            <th className="pb-2 pr-3">MFE / MAE</th>
            <th className="pb-2 pr-3">1h触达(非收益)</th>
            <th className="pb-2 pr-3">先有利/中性</th>
            <th className="pb-2">1%有利先到</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => {
            const picked = active === r.key;
            const isPassBucket = r.key === "(taken/无拒因)" || r.key === "(passed/无拒因)" || r.key === "(admitted/无拒因)";
            const selectable = !isPassBucket;
            return (
              <tr
                key={r.key}
                onClick={() => selectable && onPick(picked ? undefined : r.key)}
                className={`border-b border-surface-border/60 ${
                  selectable ? "cursor-pointer hover:bg-surface-border/30" : ""
                } ${picked ? "bg-accent/[0.06]" : ""}`}
              >
                <td className="py-3 pr-3 font-medium text-slate-200">{rejectLabel(r.key)}</td>
                <td className="py-3 pr-3 font-mono text-slate-300">{r.count}</td>
                <td className="py-3 pr-3 font-mono text-slate-500">
                  {r.evaluable}
                  <div className="text-[10px] text-slate-600">
                    币{r.symbol_count ?? 0} / 小时簇{r.event_hour_count ?? 0}
                  </div>
                </td>
                <td className={`py-3 pr-3 font-mono ${retTone(r.avg_ret_1h)}`}>
                  {pct(r.avg_ret_1h)}
                  {r.avg_ret_1h_ci95_low != null && r.avg_ret_1h_ci95_high != null ? (
                    <div className="text-[10px] text-slate-600">
                      {pct(r.avg_ret_1h_ci95_low)}~{pct(r.avg_ret_1h_ci95_high)}
                    </div>
                  ) : null}
                </td>
                <td className={`py-3 pr-3 font-mono ${retTone(r.avg_ret_5m)}`}>{pct(r.avg_ret_5m)}</td>
                <td className="py-3 pr-3 font-mono text-xs text-slate-400">
                  {pct(r.avg_mfe)} / {pct(r.avg_mae)}
                </td>
                <td className="py-3">
                  {isPassBucket ? (
                    <span className="text-xs text-slate-600">—</span>
                  ) : (
                    <Badge tone={tone(r.touch_rate_1h ?? r.should_pass_rate)}>
                      {(r.touch_rate_1h ?? r.should_pass_rate) === null
                        ? "—" : pct(r.touch_rate_1h ?? r.should_pass_rate, 0)}
                    </Badge>
                  )}
                </td>
                <td className="py-3 pr-3 font-mono text-xs text-slate-400">
                  {pct(r.first_favorable_rate, 0)}
                  <div className="text-[10px] text-slate-600">
                    明显{r.first_extreme_known_count ?? 0} / 中性{r.first_extreme_neutral_count ?? 0}
                  </div>
                </td>
                <td className="py-3 font-mono text-xs text-slate-400">
                  {pct(r.favorable_before_adverse_rate, 0)}
                  <div className="text-[10px] text-slate-600">n={r.first_threshold_known_count ?? 0}</div>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
      <div className="mt-2 text-[10px] text-slate-600">
        有利触达口径：1h 路径 MFE ≥ {pct(winThresh, 0)}；“1%有利先到”只统计新版本开始后可观测的对称 ±1% 先穿越，不是实际止盈止损。
        95%CI 为未做市场事件聚类调整的描述区间，必须同时看币种数和小时簇数。
      </div>
    </div>
  );
}

function liveExitReasonLabel(reason: ShadowExitVariant["exit_reason"]): string {
  if (reason === "tp") return "微峰止盈";
  if (reason === "stop") return "硬止损";
  if (reason === "timeout") return "窗末收口";
  if (reason === "trailing_stop") return "斜率追踪";
  return "跟踪中";
}

function liveExitReasonClass(reason: ShadowExitVariant["exit_reason"]): string {
  if (reason === "tp") return "border-status-ok text-status-ok";
  if (reason === "trailing_stop") return "border-amber-400 text-amber-300";
  if (reason === "stop") return "border-status-bad text-status-bad";
  if (reason === "timeout") return "border-slate-500 text-slate-400";
  return "border-surface-border text-slate-600";
}

function hasRealMoneyExit(row: Candidate): boolean {
  const exitStatus = String(row.exit_execution_status || "").toUpperCase();
  const status = String(row.execution_status || "").toUpperCase();
  if (exitStatus === "CLOSED" || status === "CLOSED") return true;
  if (row.realized_return_ratio != null && Number.isFinite(Number(row.realized_return_ratio))) {
    return true;
  }
  if (row.exit_price != null && Number.isFinite(Number(row.exit_price))) return true;
  return false;
}

function pxAtrTitle(state: ShadowExitVariantsState | null): string {
  const v = state?.variants?.trail_px_atr;
  if (!v) return "";
  const reason = v.exit_reason ?? null;
  const label = reason === "trailing_stop" ? "现价ATR"
    : reason === "tp" ? "现价ATR微峰"
    : reason === "stop" ? "现价ATR硬止"
    : "现价ATR跟";
  const atr = v.atr_pct != null ? `${(v.atr_pct * 100).toFixed(1)}%` : "—";
  const trail = v.trail_stop_return != null ? pct(v.trail_stop_return) : "—";
  const armed = v.trail_active ? "已激活" : "未激活";
  return `旁路现价×(1−ATR)只上移 · ${label} · ${armed} · ATR${atr} · 止损收益${trail} · 峰${pct(v.peak_return)} · 出场${pct(v.exit_return)}`;
}

function LiveExitBadge({
  state,
  muted = false,
  contrast = false,
}: {
  state: ShadowExitVariantsState | null;
  muted?: boolean;
  contrast?: boolean;
}) {
  const name = resolveExitPrimary(state);
  if (!state || !name) return <span className="text-slate-600">—</span>;
  const v: ShadowExitVariant | undefined = state.variants[name];
  const reason = v?.exit_reason ?? null;
  const label = contrast ? `试算·${liveExitReasonLabel(reason)}` : liveExitReasonLabel(reason);
  const act = v?.activation != null ? `${(v.activation * 100).toFixed(1)}%` : "—";
  const dd = v?.drawdown != null ? `${(v.drawdown * 100).toFixed(1)}%` : "—";
  const win = v?.window_s != null ? `${Math.round(v.window_s / 60)}m` : "—";
  const hs = v?.hard_stop != null ? `${(v.hard_stop * 100).toFixed(1)}%` : "—";
  const pxTitle = pxAtrTitle(state);
  const title = [
    `${exitVariantLabel(name)} · ${liveExitReasonLabel(reason)} · 微峰${win}/${act}/回撤${dd} · 硬止损${hs} · 峰${pct(v?.peak_return)} · 出场${pct(v?.exit_return)}`,
    pxTitle,
  ].filter(Boolean).join("\n");
  return (
    <span
      title={title}
      className={`rounded border px-1.5 py-0.5 text-[10px] font-mono ${
        contrast || muted
          ? "border-surface-border text-slate-500"
          : liveExitReasonClass(reason)
      } ${muted ? "opacity-70" : ""}`}
    >
      {label}
    </span>
  );
}

function RealMoneyExitBadge({ row }: { row: Candidate }) {
  const reason = row.exit_reason || "CLOSED";
  const label = frameReasonLabel(reason);
  return (
    <span
      title={`真钱 · ${label} · 已实现${pct(row.realized_return_ratio)} · 平仓价${num(row.exit_price, 6)}`}
      className="rounded border border-sky-400 px-1.5 py-0.5 text-[10px] font-mono text-sky-300"
    >
      {label}
    </span>
  );
}

function candidateCreatedTs(row: Candidate): number | null {
  const raw = row.created_ts_s ?? row.created_ts;
  return raw != null && Number.isFinite(Number(raw)) ? Number(raw) : null;
}

function candidateSignalPx(row: Candidate): number | null {
  const raw = row.signal_px ?? row.signal_price;
  return raw != null && Number.isFinite(Number(raw)) && Number(raw) > 0 ? Number(raw) : null;
}

function clock(ts: number | null | undefined): string {
  if (ts == null || !Number.isFinite(ts) || ts <= 0) return "—";
  return new Date(ts * 1000).toLocaleString("zh-CN", {
    month: "numeric",
    day: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    hour12: false,
  });
}

function simExitTiming(row: Candidate, state: ShadowExitVariantsState | null): {
  exited: boolean;
  ts: number | null;
  holdS: number | null;
} {
  const created = candidateCreatedTs(row);
  const name = resolveExitPrimary(state);
  const variantTs = name ? state?.variants?.[name]?.exit_ts_s : null;
  const exitTs = variantTs ?? row.shadow_exit_ts_s ?? null;
  if (exitTs != null && created != null) {
    return { exited: true, ts: exitTs, holdS: Math.max(0, exitTs - created) };
  }
  const last = row.last_stamp_ts_s ?? row.last_stamp_ts ?? null;
  if (created != null && last != null && last >= created) {
    return { exited: false, ts: null, holdS: last - created };
  }
  return { exited: false, ts: null, holdS: null };
}

function realExitTiming(row: Candidate): { ts: number | null; holdS: number | null } {
  const end = row.closed_ts_s ?? null;
  const start = row.position_opened_ts_s ?? row.filled_ts_s ?? candidateCreatedTs(row);
  if (end != null && start != null) {
    return { ts: end, holdS: Math.max(0, end - start) };
  }
  return { ts: end, holdS: null };
}

function ExitTimingLine({
  exited,
  ts,
  holdS,
  muted,
  title,
}: {
  exited: boolean;
  ts: number | null;
  holdS: number | null;
  muted?: boolean;
  title: string;
}) {
  const text = exited
    ? `${clock(ts)} · ${dur(holdS)}`
    : holdS != null
      ? `跟 ${dur(holdS)}`
      : "—";
  return (
    <div
      title={title}
      className={`mt-0.5 font-mono text-[10px] ${muted ? "text-slate-600" : "text-slate-500"}`}
    >
      {text}
    </div>
  );
}

function CandidateExitCell({ row, state }: { row: Candidate; state: ShadowExitVariantsState | null }) {
  const real = hasRealMoneyExit(row);
  const blocked = !shadowPassed(row.decision);
  const sim = simExitTiming(row, state);
  const simTitle = sim.exited
    ? `函数试算出场 ${time(sim.ts)} · 持仓 ${dur(sim.holdS)}`
    : `函数试算跟踪中 · 已盖 ${dur(sim.holdS)}`;
  if (real) {
    const realT = realExitTiming(row);
    return (
      <div>
        <span className="inline-flex flex-wrap items-center gap-1">
          <RealMoneyExitBadge row={row} />
          <LiveExitBadge state={state} contrast />
        </span>
        <ExitTimingLine
          exited
          ts={realT.ts}
          holdS={realT.holdS}
          title={`真钱平仓 ${time(realT.ts)} · 持仓 ${dur(realT.holdS)}；${simTitle}`}
        />
      </div>
    );
  }
  return (
    <div>
      <LiveExitBadge state={state} muted={blocked} />
      <ExitTimingLine
        exited={sim.exited}
        ts={sim.ts}
        holdS={sim.holdS}
        muted={blocked}
        title={simTitle}
      />
    </div>
  );
}

function DetailTable({
  rows,
  total,
  selectedCandidateId,
  selectedLifecycleId,
  onMicro,
  onLifecycle,
  strategy,
}: {
  rows: Candidate[];
  total: number;
  selectedCandidateId?: string;
  selectedLifecycleId?: string;
  onMicro: (candidateId: string | undefined, discoveryId?: string) => void;
  onLifecycle: (candidateId: string | undefined, discoveryId?: string) => void;
  strategy?: string;
}) {
  const strat = strategy ?? "";
  const exitSimRow = usesExitSim(strat);
  const showRadarScore = strat === "radar";
  return (
    <div className="overflow-x-auto">
      <div className="mb-2 text-xs text-slate-500">
        显示 {rows.length} / {total}（一行一条候选，不折叠
        {exitSimRow ? "；出场=函数试算，下一行是出场时刻/持仓；有平仓才显示真钱" : ""}）
      </div>
      <table className="w-full min-w-[1080px] text-left text-sm">
        <thead className="text-xs text-slate-500">
          <tr className="border-b border-surface-border">
            <th className="pb-2 pr-3">标的</th>
            <th className="pb-2 pr-3">决策</th>
            <th className="pb-2 pr-3">拒因</th>
            {showRadarScore ? <th className="pb-2 pr-3">急跌评分</th> : null}
            <th className="pb-2 pr-3" title="拦=拒点价，发射=信号价">信号价</th>
            {exitSimRow ? (
              <th className="pb-2 pr-3" title="函数试算；有平仓才显示真钱。下一行是出场时刻和持仓时长">
                出场
              </th>
            ) : null}
            <th className="pb-2 pr-3">跌幅</th>
            <th className="pb-2 pr-3">距底</th>
            {!exitSimRow ? <th className="pb-2 pr-3">1h触达(非收益)</th> : null}
            <th className="pb-2 pr-3">MFE/MAE</th>
            <th className="pb-2 pr-3" title="发现/记录时间">时间</th>
            <th className="pb-2">走查</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => {
            const state = exitSimRow ? exitVariants(r) : null;
            const bottomDist = candidateBottomDistance(r);
            const rejectText = r.reject_reason ? rejectLabel(r.reject_reason) : "—";
            return (
              <tr
                key={r.candidate_id || String(r.id)}
                className={`border-b border-surface-border/60 ${
                  r.candidate_id ? "cursor-pointer hover:bg-surface-border/20" : ""
                }`}
                onClick={() => {
                  if (!r.candidate_id) return;
                  onLifecycle(r.candidate_id);
                }}
              >
                <td className="py-2.5 pr-3 font-medium text-slate-200">
                  <BinanceChartLink symbol={r.symbol} />
                </td>
                <td className="py-2.5 pr-3">
                  <Badge tone={shadowPassed(r.decision) ? "ok" : "warn"}>
                    {shadowDecisionLabel(r.decision)}
                  </Badge>
                </td>
                <td className="py-2.5 pr-3 text-xs text-slate-400">
                  {rejectText}
                </td>
                {showRadarScore ? (
                  <td className="py-2.5 pr-3 font-mono text-slate-300">
                    {num(r.crash_severity_score)}
                  </td>
                ) : null}
                <td
                  className={`py-2.5 pr-3 font-mono text-xs ${
                    shadowPassed(r.decision) ? "text-slate-300" : "text-slate-500"
                  }`}
                  title={shadowPassed(r.decision) ? "信号价" : "拒点价（未开仓）"}
                >
                  {px(candidateSignalPx(r))}
                </td>
                {exitSimRow ? (
                  <td className="py-2.5 pr-3">
                    <CandidateExitCell row={r} state={state} />
                  </td>
                ) : null}
                <td className="py-2.5 pr-3 font-mono text-slate-400">{pct(r.drop_24h, 1)}</td>
                <td className="py-2.5 pr-3 font-mono text-xs text-slate-400" title="入场价相对最低价">
                  {pct(bottomDist, 1)}
                </td>
                {!exitSimRow ? (
                  <td className={`py-2.5 pr-3 font-mono ${retTone(r.ret_1h)}`}>{pct(r.ret_1h)}</td>
                ) : null}
                <td className="py-2.5 pr-3 font-mono text-xs text-slate-500">
                  {pct(r.mfe)} / {pct(r.mae)}
                </td>
                <td className="py-2.5 pr-3 text-xs text-slate-500">{time(r.created_ts_s ?? r.created_ts)}</td>
                <td className="py-2.5">
                  {r.candidate_id ? (
                    <div className="flex gap-1">
                      <button
                        type="button"
                        onClick={(event) => {
                          event.stopPropagation();
                          onLifecycle(r.candidate_id);
                        }}
                        className={`rounded border px-2 py-1 text-[10px] ${
                          selectedLifecycleId === r.candidate_id
                            ? "border-accent text-accent"
                            : "border-surface-border text-slate-500 hover:text-slate-300"
                        }`}
                      >
                        链路
                      </button>
                      <button
                        type="button"
                        onClick={(event) => {
                          event.stopPropagation();
                          onMicro(
                            selectedCandidateId === r.candidate_id ? undefined : r.candidate_id,
                            r.discovery_id ?? undefined,
                          );
                        }}
                        className={`rounded border px-2 py-1 text-[10px] ${
                          selectedCandidateId === r.candidate_id
                            ? "border-accent text-accent"
                            : "border-surface-border text-slate-500 hover:text-slate-300"
                        }`}
                      >
                        微观
                      </button>
                    </div>
                  ) : "—"}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
      {rows.length === 0 ? (
        <div className="py-10 text-center text-sm text-slate-500">暂无候选记录</div>
      ) : null}
    </div>
  );
}

function microFeatureLabel(feature: string): string {
  const labels: Record<string, string> = {
    price_change_1s_ratio: "1秒价格变化",
    price_change_5s_ratio: "5秒价格变化",
    price_change_60s_ratio: "60秒价格变化",
    price_change_300s_ratio: "300秒价格变化",
    aggressive_buy_1s_ratio: "1秒主动买占比",
    aggressive_buy_5s_ratio: "5秒主动买占比",
    aggressive_buy_60s_ratio: "60秒主动买占比",
    aggressive_buy_300s_ratio: "300秒主动买占比",
    aggressive_flow_imbalance_1s_ratio: "1秒主动流失衡",
    aggressive_flow_imbalance_5s_ratio: "5秒主动流失衡",
    aggressive_flow_imbalance_60s_ratio: "60秒主动流失衡",
    aggressive_flow_imbalance_300s_ratio: "300秒主动流失衡",
    sell_pressure_fading_60s_vs_300s_ratio: "60秒相对300秒卖压衰减",
    trade_count_60s: "60秒成交笔数",
    trade_count_300s: "300秒成交笔数",
    event_coverage_60s_ms: "60秒事件覆盖",
    event_coverage_300s_ms: "300秒事件覆盖",
  };
  return labels[feature] ?? feature;
}

function MicrostructureAnalysisTable({ rows }: { rows: MicrostructureFeatureStat[] }) {
  return (
    <div className="mt-4 overflow-x-auto">
      <table className="w-full min-w-[1120px] text-left text-xs">
        <thead className="text-slate-500">
          <tr className="border-b border-surface-border">
            <th className="pb-2 pr-3">阶段/特征版本</th>
            <th className="pb-2 pr-3">微观特征</th>
            <th className="pb-2 pr-3">样本/分散度</th>
            <th className="pb-2 pr-3">1h相关</th>
            <th className="pb-2 pr-3">MFE相关</th>
            <th className="pb-2 pr-3">MAE相关</th>
            <th className="pb-2 pr-3">低三分位1h</th>
            <th className="pb-2 pr-3">中三分位1h</th>
            <th className="pb-2">高三分位1h</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => {
            const low = row.bands.find((band) => band.key === "low");
            const middle = row.bands.find((band) => band.key === "middle");
            const high = row.bands.find((band) => band.key === "high");
            const bandCell = (band: typeof low) => (
              <td className={`py-2.5 pr-3 font-mono ${retTone(band?.avg_return_1h_ratio)}`}>
                {pct(band?.avg_return_1h_ratio)}
                <div className="text-[10px] text-slate-600">n={band?.count ?? 0}</div>
              </td>
            );
            return (
              <tr
                key={`${row.strategy_id}:${row.config_hash}:${row.code_version}:${row.feature_version}:${row.frame_reason}:${row.feature}`}
                className="border-b border-surface-border/60"
              >
                <td className="py-2.5 pr-3 font-mono text-slate-400">
                  {strategyLabel(row.strategy_id)} · {frameReasonLabel(row.frame_reason)}
                  <div className="text-[10px] text-slate-600">
                    {row.feature_version} · cfg {row.config_hash} · code {row.code_version}
                  </div>
                </td>
                <td className="py-2.5 pr-3 text-slate-300" title={row.feature}>
                  {microFeatureLabel(row.feature)}
                </td>
                <td className="py-2.5 pr-3 font-mono text-slate-400">
                  n={row.count}
                  <div className="text-[10px] text-slate-600">
                    币{row.symbol_count}/小时簇{row.event_hour_count}
                    {row.inference_ready ? "" : " · 仅观察"}
                  </div>
                </td>
                <td className="py-2.5 pr-3 font-mono text-slate-400">{num(row.return_1h_corr, 3)}</td>
                <td className="py-2.5 pr-3 font-mono text-slate-400">{num(row.mfe_corr, 3)}</td>
                <td className="py-2.5 pr-3 font-mono text-slate-400">{num(row.mae_corr, 3)}</td>
                {bandCell(low)}
                {bandCell(middle)}
                {bandCell(high)}
              </tr>
            );
          })}
        </tbody>
      </table>
      <div className="mt-2 text-[10px] text-slate-600">
        三分位按同一策略、配置、代码版本、阶段和微观特征版本内的特征秩划分。相关与分位差均为探索性结果，尚未做多重检验和市场事件聚类校正，不能自动写入入场门或据此改参。
      </div>
    </div>
  );
}

function MicrostructureTable({ rows }: { rows: import("../types").MicrostructureFrame[] }) {
  if (rows.length === 0) {
    return <div className="py-8 text-center text-xs text-slate-500">该候选暂无微观快照</div>;
  }
  return (
    <div className="overflow-x-auto">
      <table className="w-full min-w-[900px] text-left text-xs">
        <thead className="text-slate-500">
          <tr className="border-b border-surface-border">
            <th className="pb-2 pr-3">时间</th><th className="pb-2 pr-3">阶段/原因</th>
            <th className="pb-2 pr-3">池</th><th className="pb-2 pr-3">有效</th>
            <th className="pb-2 pr-3">60秒涨跌</th><th className="pb-2 pr-3">60秒买占</th>
            <th className="pb-2 pr-3">60秒失衡</th><th className="pb-2 pr-3">卖压衰减</th>
            <th className="pb-2">笔数/最大间隔</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => (
            <tr key={r.id} className="border-b border-surface-border/60 font-mono">
              <td className="py-2 pr-3 text-slate-500">{time(r.recorded_ts_s)}</td>
              <td className="py-2 pr-3 text-slate-300" title={`${r.engine_stage} · ${r.frame_reason}`}>
                {engineStageLabel(r.engine_stage)} · {frameReasonLabel(r.frame_reason)}
              </td>
              <td className="py-2 pr-3 text-slate-500">{poolMembershipLabel(r.pool_membership)}</td>
              <td className="py-2 pr-3">
                <Badge tone={r.input_valid ? "ok" : "warn"}>{r.input_valid ? "有效" : r.invalid_reason || "无效"}</Badge>
              </td>
              <td className={`py-2 pr-3 ${retTone(r.price_change_60s_ratio)}`}>{pct(r.price_change_60s_ratio)}</td>
              <td className="py-2 pr-3 text-slate-400">{pct(r.aggressive_buy_60s_ratio)}</td>
              <td className={`py-2 pr-3 ${retTone(r.aggressive_flow_imbalance_60s_ratio)}`}>{pct(r.aggressive_flow_imbalance_60s_ratio)}</td>
              <td className={`py-2 pr-3 ${retTone(r.sell_pressure_fading_60s_vs_300s_ratio)}`}>{pct(r.sell_pressure_fading_60s_vs_300s_ratio)}</td>
              <td className="py-2 text-slate-500">{r.trade_count_60s ?? 0} / {r.max_gap_ms ?? 0}ms</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
