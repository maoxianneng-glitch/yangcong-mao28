import { useQuery } from "@tanstack/react-query";
import { api } from "../api";
import type { ResearchScope } from "../types";

const REFETCH = 5_000;

export function useCockpit() {
  return useQuery({
    queryKey: ["cockpit", "beat"],
    queryFn: () => api.cockpit(false),
    refetchInterval: REFETCH,
  });
}

export function useLiveMicroAlbum() {
  return useQuery({
    queryKey: ["cockpit", "album"],
    queryFn: () => api.cockpit(true),
    refetchInterval: REFETCH,
  });
}

export function useRadar() {
  return useQuery({ queryKey: ["radar"], queryFn: api.radar, refetchInterval: REFETCH });
}

export function useHlReport() {
  return useQuery({
    queryKey: ["hl-report"],
    queryFn: api.hlReport,
    refetchInterval: 10_000,
  });
}

export function useBreadthSeries(hours = 24) {
  return useQuery({
    queryKey: ["breadth-series", hours],
    queryFn: () => api.breadthSeries(hours),
    refetchInterval: 60_000,
  });
}

export function useResearchSummary(scope: ResearchScope = {}) {
  return useQuery({ queryKey: ["research-summary", scope], queryFn: () => api.researchSummary(scope), refetchInterval: 15_000 });
}

export function useResearchDiagnostics(scope: ResearchScope = {}) {
  return useQuery({
    queryKey: ["research-diagnostics", scope],
    queryFn: () => api.researchDiagnostics(scope),
    refetchInterval: 5_000,
  });
}

export function useResearchMicrostructureHealth(enabled = true) {
  return useQuery({
    queryKey: ["research-microstructure-health"],
    queryFn: api.researchMicrostructureHealth,
    enabled,
    refetchInterval: 15_000,
  });
}

export function useResearchMicrostructureAnalysis(scope: ResearchScope = {}, enabled = true) {
  return useQuery({
    queryKey: ["research-microstructure-analysis", scope],
    queryFn: () => api.researchMicrostructureAnalysis(scope),
    enabled,
    refetchInterval: 60_000,
  });
}

export function useResearchMicrostructure(candidateId?: string, discoveryId?: string) {
  return useQuery({
    queryKey: ["research-microstructure", candidateId, discoveryId],
    queryFn: () => api.researchMicrostructure(candidateId || "", 500, discoveryId),
    enabled: Boolean(candidateId || discoveryId),
    refetchInterval: 15_000,
  });
}

export function useResearchWallLedger(hours = 6) {
  return useQuery({
    queryKey: ["research-wall-ledger", hours],
    queryFn: () => api.researchWallLedger(hours),
    refetchInterval: 5_000,
  });
}

export function useResearchWallLedgerEvents(symbol?: string, hours = 6) {
  return useQuery({
    queryKey: ["research-wall-ledger-events", symbol, hours],
    queryFn: () => api.researchWallLedgerEvents(symbol || "", hours),
    enabled: Boolean(symbol),
    refetchInterval: 5_000,
  });
}

export function useResearchLifecycle(candidateId?: string, discoveryId?: string) {
  return useQuery({
    queryKey: ["research-lifecycle", candidateId, discoveryId],
    queryFn: () => api.researchLifecycle(candidateId, discoveryId),
    enabled: Boolean(candidateId || discoveryId),
    refetchInterval: 15_000,
  });
}

export function useResearchWarmupEpisodes(scope: ResearchScope = {}, limit = 200, enabled = true) {
  return useQuery({
    queryKey: ["research-warmup-episodes", scope, limit],
    queryFn: () => api.researchWarmupEpisodes(scope, limit),
    enabled,
    refetchInterval: 15_000,
  });
}

export function useResearchCrashCaptures(limit = 24, enabled = true) {
  return useQuery({
    queryKey: ["research-crash-captures", limit],
    queryFn: () => api.researchCrashCaptures(limit),
    enabled,
    refetchInterval: 15_000,
  });
}

export function useResearch(
  limit = 300,
  reject?: string,
  scope: ResearchScope = {},
  enabled = true,
) {
  return useQuery({
    queryKey: ["research", limit, reject, scope],
    queryFn: () => api.research(limit, reject, scope),
    enabled,
    refetchInterval: 15_000,
  });
}

export function usePositions() {
  return useQuery({ queryKey: ["positions"], queryFn: api.positions, refetchInterval: REFETCH });
}

export function useManualHold() {
  return useQuery({ queryKey: ["manual-hold"], queryFn: api.manualHold, refetchInterval: REFETCH });
}

export function useTrades(limit = 300) {
  return useQuery({
    queryKey: ["trades", limit],
    queryFn: () => api.trades(limit),
    refetchInterval: 15_000,
  });
}
