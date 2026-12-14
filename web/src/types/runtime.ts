export interface ServerRuntimeStatus {
  severity: "ok" | "warn" | "bad";
  label: string;
  host?: {
    load1?: number | null;
    load5?: number | null;
    load15?: number | null;
    cpu_count?: number | null;
    load1_pct?: number | null;
    mem_total_gb?: number | null;
    mem_avail_gb?: number | null;
    disk_total_gb?: number | null;
    disk_free_gb?: number | null;
    disk_used_pct?: number | null;
  };
  main?: {
    pid?: number | null;
    trading_ready?: boolean;
    readiness_reason?: string;
    heartbeat_age_sec?: number | null;
    stale?: boolean;
    radar_age_sec?: number | null;
    engine_oldest_age_sec?: number | null;
    alert_count?: number;
  };
  writer?: {
    queue_depth?: number | null;
    dropped?: number | null;
    write_failures?: number | null;
    emergency_write_paused?: boolean;
    shadow_db_soft_cap_hit?: boolean;
    ok?: boolean;
  };
  queues?: {
    r45_signals?: number | null;
    paper_shadow_queue?: number | null;
    background_tasks?: number | null;
    backlog?: number | null;
  };
}

export interface CockpitResp {
  ok: boolean;
  error?: string | null;
  stale: boolean;
  age_sec: number | null;
  healthy?: boolean;
  hint?: string;
  snapshot?: Record<string, unknown>;
  server_runtime?: ServerRuntimeStatus;
}
