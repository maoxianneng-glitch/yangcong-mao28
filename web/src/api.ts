import type { TraderActivity, TraderRadar, TraderReplay, TraderResearch, TraderWatch, TraderWindow } from "./types/traderResearch";
import type {
  CockpitResp,
  MicrostructureAnalysisResp,
  MicrostructureHealthResp,
  MicrostructureListResp,
  WallLedgerEventsResp,
  WallLedgerSummaryResp,
  WallLedgerEnabledResp,
  PositionsResp,
  ManualHoldResp,
  RadarResp,
  ResearchList,
  ResearchSummary,
  ResearchScope,
  ResearchLifecycleResp,
  ResearchDiagnosticsResp,
  TradesResp,
  WarmupEpisodesResp,
  CrashCapturesResp,
  BreadthSeriesResp,
  HlReport,
  ManualHoldActionResp,
} from "./types";

async function parseJSON<T>(res: Response, url: string): Promise<T> {
  const text = await res.text();
  const contentType = res.headers.get("content-type") || "";
  if (!contentType.includes("application/json")) {
    throw new Error(`接口返回的不是 JSON：${url}`);
  }
  let payload: T & { error?: string };
  try {
    payload = JSON.parse(text) as T & { error?: string };
  } catch {
    throw new Error(`接口返回了无效 JSON：${url}`);
  }
  if (!res.ok) {
    throw new Error(payload.error || `${res.status} ${res.statusText}: ${url}`);
  }
  return payload;
}

async function fetchAPI(url: string, init?: RequestInit): Promise<Response> {
  try {
    return await fetch(url, init);
  } catch {
    throw new Error(`连不上当前观测台（${url}），请检查页面连接与接口服务`);
  }
}

let _dashToken: string | null = null;
let _dashTokenPromise: Promise<string> | null = null;

async function getDashboardToken(): Promise<string> {
  if (_dashToken) return _dashToken;
  if (!_dashTokenPromise) {
    _dashTokenPromise = (async () => {
      const res = await fetchAPI("/api/auth/bootstrap");
      const text = await res.text();
      let payload: { ok?: boolean; token?: string; error?: string };
      try {
        payload = JSON.parse(text);
      } catch {
        throw new Error("无法解析 auth bootstrap");
      }
      if (!res.ok || !payload.token) {
        throw new Error(payload.error || "获取 Dashboard Token 失败");
      }
      _dashToken = payload.token;
      return _dashToken;
    })().finally(() => {
      _dashTokenPromise = null;
    });
  }
  return _dashTokenPromise;
}

async function getJSON<T>(url: string): Promise<T> {
  const res = await fetchAPI(url);
  return parseJSON<T>(res, url);
}

async function postJSON<T>(url: string, body: unknown, opts?: { auth?: boolean }): Promise<T> {
  const headers: Record<string, string> = { "Content-Type": "application/json" };
  if (opts?.auth !== false && (
    url.includes("/api/manual-hold/")
    || url.includes("/api/research/wall-ledger/enabled")
    || url === "/api/research/trader-watchlist"
  )) {
    const token = await getDashboardToken();
    headers.Authorization = `Bearer ${token}`;
  }
  const res = await fetchAPI(url, {
    method: "POST",
    headers,
    body: JSON.stringify(body),
  });
  return parseJSON<T>(res, url);
}

function scopeQuery(scope: ResearchScope = {}): string {
  const params = new URLSearchParams();
  if (scope.strategy && scope.strategy !== "all") params.set("strategy", scope.strategy);
  if (scope.configHash) params.set("config_hash", scope.configHash);
  if (scope.configHashSchema) params.set("config_hash_schema", scope.configHashSchema);
  if (scope.codeVersion) params.set("code_version", scope.codeVersion);
  if (scope.timeRangeDays != null && scope.timeRangeDays > 0) {
    const nowS = Math.floor(Date.now() / 1000);
    params.set("from_ts_s", String(nowS - scope.timeRangeDays * 86_400));
  } else if (scope.fromTsS != null) {
    params.set("from_ts_s", String(scope.fromTsS));
  }
  if (scope.toTsS != null) params.set("to_ts_s", String(scope.toTsS));
  return params.toString();
}

function withRequestId(body: Record<string, unknown>): Record<string, unknown> {
  const supplied = body.client_request_id;
  const id = typeof supplied === "string" && supplied
    ? supplied
    : (typeof crypto !== "undefined" && crypto.randomUUID
      ? crypto.randomUUID().replace(/-/g, "")
      : `${Date.now()}${Math.random().toString(16).slice(2)}`);
  return { ...body, client_request_id: id };
}

export const api = {
  cockpit: (album = false) => getJSON<CockpitResp>(album ? "/api/cockpit?album=1" : "/api/cockpit"),
  radar: () => getJSON<RadarResp>("/api/radar"),
  research: (limit = 300, reject?: string, scope: ResearchScope = {}) =>
    getJSON<ResearchList>(
      `/api/research?${new URLSearchParams({
        limit: String(limit),
        ...(reject ? { reject } : {}),
      }).toString()}${scopeQuery(scope) ? `&${scopeQuery(scope)}` : ""}`,
    ),
  researchSummary: (scope: ResearchScope = {}) =>
    getJSON<ResearchSummary>(`/api/research/summary?${scopeQuery(scope)}`),
  researchDiagnostics: (scope: ResearchScope = {}) =>
    getJSON<ResearchDiagnosticsResp>(`/api/research/diagnostics?${scopeQuery(scope)}`),
  researchMicrostructureHealth: () =>
    getJSON<MicrostructureHealthResp>("/api/research/microstructure/health"),
  researchMicrostructureAnalysis: (scope: ResearchScope = {}) =>
    getJSON<MicrostructureAnalysisResp>(
      `/api/research/microstructure/analysis?${scopeQuery(scope)}`,
    ),
  researchMicrostructure: (candidateId: string, limit = 500, discoveryId?: string) => {
    const params = new URLSearchParams({ limit: String(limit) });
    if (candidateId) params.set("candidate_id", candidateId);
    // discovery_id 优先：微观帧是按 pool 发现 episode 持续采集的
    // candidate_id跟这份采集历史脱钩，传discovery_id才能查到同一symbol真实采集的帧。
    if (discoveryId) params.set("discovery_id", discoveryId);
    return getJSON<MicrostructureListResp>(`/api/research/microstructure?${params.toString()}`);
  },
  researchWallLedger: (hours = 6) =>
    getJSON<WallLedgerSummaryResp>(
      `/api/research/wall-ledger?${new URLSearchParams({ hours: String(hours) }).toString()}`,
    ),
  researchWallLedgerEvents: (symbol: string, hours = 6, limit = 800) =>
    getJSON<WallLedgerEventsResp>(
      `/api/research/wall-ledger/events?${new URLSearchParams({
        symbol,
        hours: String(hours),
        limit: String(limit),
      }).toString()}`,
    ),
  researchWallLedgerEnabled: (enabled: boolean) =>
    postJSON<WallLedgerEnabledResp>("/api/research/wall-ledger/enabled", { enabled }),
  researchLifecycle: (candidateId?: string, discoveryId?: string) => {
    const params = new URLSearchParams();
    if (candidateId) params.set("candidate_id", candidateId);
    if (discoveryId) params.set("discovery_id", discoveryId);
    return getJSON<ResearchLifecycleResp>(`/api/research/lifecycle?${params.toString()}`);
  },
  researchWarmupEpisodes: (scope: ResearchScope = {}, limit = 200) => {
    const params = new URLSearchParams({ limit: String(limit) });
    const scoped = scopeQuery(scope);
    return getJSON<WarmupEpisodesResp>(
      `/api/research/warmup-episodes?${params.toString()}${scoped ? `&${scoped}` : ""}`,
    );
  },
  breadthSeries: (hours = 24) =>
    getJSON<BreadthSeriesResp>(
      `/api/research/breadth-series?${new URLSearchParams({ hours: String(hours) }).toString()}`,
    ),
  researchCrashCaptures: (limit = 24) =>
    getJSON<CrashCapturesResp>(
      `/api/research/crash-captures?${new URLSearchParams({ limit: String(limit) }).toString()}`,
    ),
  positions: () => getJSON<PositionsResp>("/api/positions"),
  manualHold: () => getJSON<ManualHoldResp>("/api/manual-hold"),
  manualHoldAction: (body: Record<string, unknown>) =>
    postJSON<ManualHoldActionResp>("/api/manual-hold/action", withRequestId(body)),
  manualHoldActionStatus: (id: string) =>
    getJSON<ManualHoldActionResp>(`/api/manual-hold/action?id=${encodeURIComponent(id)}`),
  manualHoldWhitelist: (body: Record<string, unknown>) =>
    postJSON<ManualHoldActionResp>("/api/manual-hold/whitelist", withRequestId(body)),
  trades: (limit = 300) => getJSON<TradesResp>(`/api/trades?limit=${limit}`),
  traderResearch: () => getJSON<TraderResearch>("/api/research/traders"),
  traderActivity: () => getJSON<TraderActivity>("/api/research/trader-activity"),
  traderRadar: () => getJSON<TraderRadar>("/api/research/trader-radar?market_only=1"),
  traderWindow: (start: number, end: number, step: number, scope: string, offset: number, btc: boolean) =>
    getJSON<TraderWindow>("/api/research/trader-window?" + new URLSearchParams({
      start: String(start), end: String(end), step: String(step), scope, offset: String(offset), btc: btc ? "1" : "0",
    })),
  traderReplay: (id: string) => getJSON<TraderReplay>("/api/research/trader-replay?id=" + encodeURIComponent(id)),
  saveTraderWatch: (item: TraderWatch | (Pick<TraderWatch, "platform" | "id"> & { status: "remove" })) =>
    postJSON<{ ok: boolean; watchlist: TraderWatch[] }>("/api/research/trader-watchlist", item),
  hlReport: () => getJSON<HlReport>("/api/hl/report"),
};
