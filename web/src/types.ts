export type { CockpitResp, ServerRuntimeStatus } from "./types/runtime";

export interface ShadowExitVariant {
  activation: number;
  drawdown: number;
  peak_return: number;
  exit_return: number | null;
  exit_reason: "tp" | "stop" | "timeout" | "trailing_stop" | null;
  exit_ts_s: number | null;
  window_s?: number;
  hard_stop?: number;
  kind?: string;
  atr_pct?: number;
  trail_active?: boolean;
  trailing_active?: boolean;
  trailing_stop_price?: number | null;
  trail_stop_return?: number | null;
  micro_activation?: number;
  micro_drawdown?: number;
}

export interface ShadowExitVariantsState {
  version: number;
  primary: string;
  tracking_started_age_s: number;
  path_complete: boolean;
  variants: Record<string, ShadowExitVariant>;
}

/** 影子研究微观字段（存在 metrics_json 里）。 */
export interface ShadowCandidateMetrics {
  minute_volume_peak_ratio?: number | null;
  minute_volume_lookback_h?: number | null;
  minute_volume_ratio_min?: number | null;
  enhanced_qualified?: boolean | null;
  flow_pullback_ratio?: number | null;
  flow_pullback_ok?: boolean | null;
  signal_delay_from_low_s?: number | null;
  trailing_atr_pct?: number | null;
  episode_low?: number | null;
  bottom_distance?: number | null;
  cvd_recovery_ratio?: number | null;
  cvd_recovering?: boolean | null;
  reclaim_3s_ratio_confirm?: number | null;
  reclaim_soft_ok?: boolean | null;
  oi_surge_risk?: boolean | null;
  bottom_distance_risk?: boolean | null;
  sig_delta_persist_ms?: number | null;
  sig_buy_vs_flush_peak?: number | null;
}

export interface Candidate {
  id: number;
  candidate_id?: string;
  discovery_id?: string | null;
  code_version?: string;
  research_schema_version?: string;
  label_quality_json?: Record<string, unknown> | string;
  shadow_exit_variants_json?: ShadowExitVariantsState | string;
  v5_evaluated?: number;
  created_ts_s: number;
  created_ts?: number;
  symbol: string;
  strategy_id: string;
  strategy_display_name?: string;
  strategy?: string;
  direction: string;
  decision: string;
  reject_reason: string;
  regime_flags: string[] | string;
  setup_type: string;
  score_model: string;
  /** ABS 主字段；旧样本可能只有 base_v4_score / final_v5_score */
  impact_score_A?: number | null;
  b_final?: number | null;
  signal_strength_S?: number | null;
  a_components?: Record<string, number> | string;
  /** @deprecated 研究库物理列兼容 */
  base_v4_score?: number | null;
  /** @deprecated 研究库物理列兼容 */
  final_v5_score?: number | null;
  crash_severity_score: number | null;
  /** @deprecated */
  base_v4_components?: Record<string, number> | string;
  /** @deprecated */
  v5_components?: Record<string, number> | string;
  metrics_json: (Record<string, number> & ShadowCandidateMetrics) | string;
  entry_type?: string;
  v4_total?: number;
  v4_components?: Record<string, number> | string;
  drawdown_24h_ratio: number;
  volume_rate_multiple: number;
  aggressive_buy_ratio: number;
  left_leg_drawdown_ratio: number;
  signal_price: number;
  size_multiplier: number;
  drop_24h: number;
  vol_spike: number;
  buy_ratio: number;
  crash_depth: number;
  signal_px: number;
  position_mult: number;
  config_hash: string;
  btc_regime: string;
  ret_1m: number | null;
  ret_5m: number | null;
  ret_15m: number | null;
  ret_30m: number | null;
  ret_1h: number | null;
  mfe: number | null;
  mae: number | null;
  first_extreme: string | null;
  first_threshold_cross?: "favorable" | "adverse" | null;
  time_to_favorable_threshold_s?: number | null;
  time_to_adverse_threshold_s?: number | null;
  order_intent_id?: string;
  execution_status?: string;
  fill_price?: number | null;
  fee_usdt?: number | null;
  slippage_bps?: number | null;
  exit_reason?: string | null;
  exit_price?: number | null;
  realized_pnl?: number | null;
  realized_pnl_usdt?: number | null;
  realized_return_ratio?: number | null;
  entry_execution_status?: string;
  exit_execution_status?: string;
  shadow_exit_ts_s?: number | null;
  closed_ts_s?: number | null;
  filled_ts_s?: number | null;
  position_opened_ts_s?: number | null;
  last_stamp_ts_s?: number | null;
  last_stamp_ts?: number | null;
  done: number;
}

export interface ResearchList {
  items: Candidate[];
  total: number;
  note?: string;
}

export interface GroupMetric {
  key: string;
  count: number;
  evaluable: number;
  avg_ret_5m: number | null;
  avg_ret_1h: number | null;
  avg_mfe: number | null;
  avg_mae: number | null;
  should_pass_rate: number | null;
  touch_rate_1h?: number | null;
  first_favorable_rate?: number | null;
  first_favorable_conditional_rate?: number | null;
  first_extreme_known_count?: number;
  first_extreme_neutral_count?: number;
  first_threshold_known_count?: number;
  favorable_before_adverse_rate?: number | null;
  avg_ret_1h_ci95_low?: number | null;
  avg_ret_1h_ci95_high?: number | null;
  touch_rate_1h_ci95_low?: number | null;
  touch_rate_1h_ci95_high?: number | null;
  symbol_count?: number;
  event_hour_count?: number;
  path_complete_n?: number;
  primary_exit_n?: number;
  avg_primary_exit_return?: number | null;
}

export interface WarmupEpisodeEvent {
  id?: number;
  event_ts_s?: number;
  observed_ts_s?: number;
  symbol?: string;
  kind?: string;
  peak_vol?: number | null;
  episode_low?: number | null;
  cont_hits?: number | null;
  peak_resets?: number | null;
  cascade_level?: number | null;
  warmup_escalated?: number | boolean | null;
  first_hit_ts_s?: number | null;
  last_hit_ts_s?: number | null;
  break_reason?: string;
  validation_mode?: string;
  in_actual_watchlist?: number | boolean | null;
  in_shadow_warmup?: number | boolean | null;
  shadow_rank?: number | null;
  config_hash?: string;
  code_version?: string;
  metrics?: Record<string, unknown>;
}

export interface WarmupEpisodesResp {
  ok: boolean;
  error?: string | null;
  events: WarmupEpisodeEvent[];
  active_episodes?: Array<Record<string, unknown>>;
  compare?: {
    validation_mode_default?: string;
    actual_warmup?: string[];
    shadow_warmup?: string[];
    overlap?: string[];
    shadow_only?: string[];
    actual_only?: string[];
    overlap_count?: number;
    shadow_only_count?: number;
    actual_only_count?: number;
    escalated_symbols?: string[];
    escalated_count?: number;
    event_counts_by_kind?: Record<string, number>;
    event_counts_by_mode?: Record<string, number>;
    note?: string;
  };
  config?: Record<string, unknown>;
  runtime_versions?: Record<string, unknown>;
}

export interface CrashCaptureItem {
  event_ts_s?: number;
  symbol: string;
  discovery_source?: string;
  source_label?: string;
  score?: number | null;
  trigger_px?: number | null;
  drop_1m?: number | null;
  drop_3m?: number | null;
  drop_24h?: number | null;
  in_crash_now?: boolean;
  candidate_id?: string;
  discovery_id?: string;
}

export interface CrashCapturesResp {
  ok: boolean;
  error?: string | null;
  items: CrashCaptureItem[];
  counts?: {
    n?: number;
    unique_symbols?: number;
    direct?: number;
    promoted?: number;
  };
  lock?: Record<string, unknown>;
  note?: string;
  runtime_versions?: Record<string, unknown>;
}

export interface ResearchSummary {
  overall: {
    total: number;
    taken: number;
    signal_emitted?: number;
    paper_trading?: number;
    rejected: number;
    admitted?: number;
    win_threshold_1h: number;
    evaluable?: number;
    path_complete_n?: number;
  };
  by_decision: GroupMetric[];
  by_reject: GroupMetric[];
  by_strategy?: GroupMetric[];
  by_config?: GroupMetric[];
  by_config_hash_schema?: GroupMetric[];
  by_code_version?: GroupMetric[];
  funnel?: { stage: string; decision: string; n: number }[];
  funnel_unlinked_count?: number | null;
  funnel_unlinked_scope?: string;
  inference_blocked?: boolean;
  warnings?: string[];
  note?: string;
  sample_insufficient?: boolean;
  runtime_versions?: RuntimeVersions;
}

export interface RuntimeVersions {
  ok?: boolean;
  error?: string | null;
  schema?: string;
  code_version?: string;
  by_strategy?: Record<string, string>;
  source?: string;
  cockpit_age_sec?: number;
  authoritative?: boolean;
}


export interface FunnelEventRow {
  id?: number;
  stage: string;
  decision: string;
  created_ts?: number;
  created_ts_s?: number;
  event_ts_s?: number;
  reason?: string | null;
  reject_reason?: string | null;
  context?: Record<string, unknown>;
}

export interface ResearchLifecycleResp {
  ok: boolean;
  error?: string;
  candidate_id?: string | null;
  discovery_id?: string | null;
  candidates: Candidate[];
  events: FunnelEventRow[];
}

export interface ResearchPeriodStats {
  candidate_count: number;
  signal_emitted_count: number;
  rejected_count: number;
  order_submitted_count: number;
  filled_count: number;
  position_opened_count: number;
  top_rejects: { reason: string; n: number }[];
}

export interface ResearchDiagnosticsResp {
  ok: boolean;
  error?: string | null;
  strategy_id?: string;
  cockpit: {
    ok?: boolean;
    stale?: boolean;
    age_sec?: number | null;
    error?: string | null;
  };
  runtime?: {
    startup_ready?: boolean;
    manual_entry_paused?: boolean;
    data_freshness?: {
      radar_age_sec?: number | null;
      engine_oldest_age_sec?: number | null;
      engine_freshest_age_sec?: number | null;
    };
    research_writer?: {
      queue_depth?: number;
      queue_capacity?: number;
      dropped?: number;
      write_failures?: number;
      last_error?: string;
      emergency_write_paused?: boolean;
      emergency_pause_reason?: string;
    };
    research_microstructure?: {
      enabled?: boolean;
      running?: boolean;
      observed_symbol_count?: number;



    };
    queues?: Record<string, number>;
    oms?: {
      unresolved?: number;
      audit_unresolved?: number;
      active_blocker_count?: number;
      stream_connected?: boolean;
      stream_state?: "waiting_first_event" | "active" | "reconnecting" | "error" | string;
      last_stream_success_age_sec?: number | null;
      last_stream_error_age_sec?: number | null;
      last_event_age_sec?: number | null;
      last_reconcile_age_sec?: number | null;
      last_reconcile_ok?: boolean;
      ack_latency_avg_ms_24h?: number | null;
      signal_to_submit_avg_ms_24h?: number | null;
      status_counts?: Record<string, number>;
    };
  };
  current: ResearchPeriodStats;
  previous?: ResearchPeriodStats | null;
  last_activity?: {
    last_candidate_ts_s?: number | null;
    last_funnel_event_ts_s?: number | null;
    last_signal_emitted_ts_s?: number | null;
    last_order_submitted_ts_s?: number | null;
    last_filled_ts_s?: number | null;
    last_position_opened_ts_s?: number | null;
  };
  funnel?: Array<{
    stage: string;
    decision: string;
    n: number;
    last_event_ts_s?: number | null;
  }>;
  diagnosis?: string[];
  unlinked_events_scope?: string;
  unlinked_events?: Array<{
    id: number;
    candidate_id?: string;
    discovery_id?: string;
    symbol: string;
    strategy: string;
    stage: string;
    decision: string;
    reason?: string;
    created_ts: number;
    context?: Record<string, unknown>;
  }>;
}

export interface MicrostructureFrame {
  id: number;
  symbol: string;
  discovery_id?: string | null;
  candidate_id?: string | null;
  pool_source: string;
  pool_membership: "actual" | "shadow_only" | string;
  engine_stage: string;
  frame_reason: string;
  frame_end_ts_ms: number;
  recorded_ts_s: number;
  input_valid: number;
  invalid_reason?: string;
  valid_windows?: Record<string, boolean>;
  aggressive_buy_60s_ratio?: number | null;
  aggressive_flow_imbalance_60s_ratio?: number | null;
  aggressive_flow_imbalance_300s_ratio?: number | null;
  sell_pressure_fading_60s_vs_300s_ratio?: number | null;
  price_change_60s_ratio?: number | null;
  trade_count_60s?: number;
  max_gap_ms?: number;
}

export interface MicrostructureListResp {
  ok: boolean;
  error?: string | null;
  items: MicrostructureFrame[];
  total: number;
  note?: string;
}

export type WallEventKind =
  | "appeared"
  | "pulled"
  | "eaten"
  | "flicker"
  | "iceberg"
  | "layering"
  | "bait_confirmed"
  | "bait_failed";

export interface WallLedgerSymbolRow {
  symbol: string;
  n: number;
  appeared: number;
  pulled: number;
  eaten: number;
  flicker: number;
  iceberg: number;
  layering: number;
  bait_confirmed: number;
  bait_failed: number;
  last_ts_s?: number | null;
  in_crash: number;
  warmup_rank?: number | null;
  watched?: boolean;
}

export interface WallLedgerHealth {
  enabled?: boolean;
  switch_on?: boolean;
  telemetry_on?: boolean;
  running?: boolean;
  feature_version?: string;
  observed_symbol_count?: number;
  priority_symbol_count?: number;
  crash_symbol_count?: number;
  warmup_top?: number;
  book_updates?: number;
  events_written?: number;
  bars_written?: number;
  raw_frames_written?: number;
  events_dropped?: number;
  pending_event_count?: number;
  history_incomplete_symbol_count?: number;
  unsubscribe_pending_count?: number;
  unsubscribe_ok?: number;
  unsubscribe_failures?: number;
  write_failures?: number;
  last_error?: string;
  depth_subscription_mode?: string;
  transport_role?: string;
  subscribed_symbol_count?: number;
}

export interface WallLedgerSummaryResp {
  ok: boolean;
  error?: string | null;
  note?: string;
  hours: number;
  since_ts_s: number;
  health: WallLedgerHealth;
  watched: { warmup_top: string[]; crash: string[] };
  kinds: Record<string, number>;
  symbols: WallLedgerSymbolRow[];
  event_count: number;
  truncated?: boolean;
}

export interface WallLedgerEnabledResp {
  ok: boolean;
  error?: string;
  enabled?: boolean | null;
  env_key?: string;
  note?: string;
}

export interface WallLedgerEvent {
  ts_s: number;
  symbol: string;
  side: "bid" | "ask" | string;
  price: number;
  event_kind: WallEventKind | string;
  peak_notional?: number | null;
  flicker_n?: number | null;
  fate?: string | null;
  bounce_high?: number | null;
  opposite_follow?: number | null;
  mid_price?: number | null;
  pool_source?: string | null;
  in_crash?: number | null;
  warmup_rank?: number | null;
  feature_version?: string | null;
  config_hash?: string | null;
  code_version?: string | null;
  details?: {
    tape_notional?: number | null;
    dropped_notional?: number | null;
    size_to_fill?: number | null;
    size_to_fill_unusable?: number | null;
    approach?: number | null;
    pulled_on_approach?: number | null;
    buy_notional?: number | null;
    sell_notional?: number | null;
    opposite_notional?: number | null;
    bait_min_notional?: number | null;
    bait_reason?: string | null;
    cluster_n?: number | null;
    left_visible_book?: number | null;
    rel_thickness?: number | null;
    [key: string]: unknown;
  };
}

export interface WallLedgerEventsResp {
  ok: boolean;
  error?: string | null;
  note?: string;
  symbol?: string | null;
  hours: number;
  since_ts_s: number;
  items: WallLedgerEvent[];
  total: number;
  limit: number;
  truncated?: boolean;
}

export interface MicrostructureHealthResp {
  ok: boolean;
  error?: string | null;
  database_bytes: number;
  database_mib: number;
  health: {
    enabled?: boolean;
    running?: boolean;
    observed_symbol_count?: number;
    actual_symbol_count?: number;
    shadow_only_symbol_count?: number;
    valid_symbol_count?: number;
    trade_events_ingested?: number;
    trade_events_dropped?: number;
    frames_written?: number;
    pending_periodic_count?: number;
    pending_event_count?: number;
    event_frames_dropped?: number;
    write_failures?: number;
    last_write_duration_ms?: number;
    periodic_persistence_paused?: boolean;
    periodic_pause_reason?: string;
    all_persistence_paused?: boolean;
    all_pause_reason?: string;
    last_error?: string;
    last_loop_ts_s?: number;
    feature_version?: string;
    shadow_reconnects?: number;
    periodic_frames_coalesced?: number;
  };
  writer?: {
    buffered_writes?: boolean;
    queue_depth?: number;
    queue_capacity?: number;
    enqueued?: number;
    completed?: number;
    dropped?: number;
    write_failures?: number;
    last_error?: string;
    emergency_write_paused?: boolean;
    emergency_pause_reason?: string;
  };
}

export interface MicrostructureQuantileBand {
  key: "low" | "middle" | "high";
  count: number;
  feature_min: number;
  feature_max: number;
  feature_avg: number | null;
  avg_return_1h_ratio: number | null;
  avg_return_1h_ci95_low: number | null;
  avg_return_1h_ci95_high: number | null;
  avg_mfe_ratio: number | null;
  avg_mae_ratio: number | null;
  positive_1h_rate: number | null;
  touch_rate_1h: number | null;
}

export interface MicrostructureFeatureStat {
  strategy_id: string;
  config_hash: string;
  config_hash_schema?: string;
  code_version: string;
  feature_version: string;
  frame_reason: string;
  feature: string;
  count: number;
  symbol_count: number;
  event_hour_count: number;
  avg: number | null;
  min: number | null;
  max: number | null;
  return_1h_corr: number | null;
  mfe_corr: number | null;
  mae_corr: number | null;
  inference_ready: boolean;
  sample_insufficient: boolean;
  bands: MicrostructureQuantileBand[];
}

export interface MicrostructureCoverageStat {
  pool_membership: string;
  frame_count: number;
  periodic_count: number;
  periodic_valid_count: number;
  periodic_valid_rate: number | null;
  event_count: number;
  event_valid_count: number;
  event_valid_rate: number | null;
  valid_count: number;
  valid_rate: number | null;
  avg_subscription_age_s: number | null;
  avg_last_event_age_ms: number | null;
  avg_max_gap_ms: number | null;
  invalid_reasons: Record<string, number>;
  feature_versions: Record<string, number>;
}

export interface MicrostructureAnalysisResp {
  ok: boolean;
  error?: string | null;
  overall: {
    joined_frame_count: number;
    deduplicated_frame_count: number;
    valid_frame_count: number;
    invalid_frame_count: number;
    candidate_count: number;
    feature_versions: Record<string, number>;
    source_row_limit: number;
    source_rows_truncated: boolean;
  };
  features: MicrostructureFeatureStat[];
  coverage: MicrostructureCoverageStat[];
  coverage_scope: { row_limit: number; source_rows_truncated: boolean };
  note?: string;
}

export interface ResearchScope {
  strategy?: string;
  configHash?: string;
  configHashSchema?: string;
  codeVersion?: string;
  /** 请求时按当前时间滚动计算 from_ts_s，避免页面久挂窗口漂移。 */
  timeRangeDays?: number;
  fromTsS?: number;
  toTsS?: number;
}

export interface LivePosition {
  symbol: string;
  name: string;
  entry: number;
  price: number;
  amount: number;
  quantity_base: number;
  pnl_pct: number;
  pnl_usdt: number;
  notional: number;
  margin: number;
  margin_committed_usdt: number;
  leverage: number;
  has_native_sl: boolean;
  native_sl: number | null;
  native_sl_id: string;
  dist_to_sl: number | null;
  worst_loss_usdt: number;
  trailing_active: boolean;
  trailing_stop: number | null;
  opened_at: number;
  impact_score_A?: number;
  b_final?: number;
  signal_strength_S?: number;
  /** @deprecated 旧持仓快照 */
  v4_score?: number;
  final_v5_score?: number;
  base_v4_score?: number;
  position_mult: number;
  size_multiplier: number;
  risk_template: string;
  user_managed: boolean;
  entry_type: string;
  execution_method: string;
  position_origin: string;
  danger: number;
}

/** 微观快照（cockpit.live_micro；v3 字段，book_source=live）。 */
export interface PaperMicroSnapshot {
  schema?: string;
  source_snapshot_schema?: string;
  timing?: Record<string, unknown>;
  structure?: Record<string, unknown>;
  flow?: Record<string, unknown>;
  book?: Record<string, unknown>;
  leverage_crowd?: Record<string, unknown>;
  quality?: {
    status?: string;
    groups?: Record<string, string>;
    missing?: string[];
    input_valid?: number | null;
    invalid_reason?: string | null;
    legacy_partial?: number | null;
    required_fields?: Record<string, string[]>;
    missing_required?: Record<string, string[]>;
    missing_optional?: string[];
    group_analysis_eligible?: Record<string, boolean>;
    analysis_eligible?: number | null;
    analysis_exclusion_reasons?: string[];
    execution?: {
      status?: string;
      same_frame?: number | null;
      fill_source?: string;
      fill_model?: string;
      fill_fallback_used?: number | null;
      fill_book_snapshot_id?: string;
      snapshot_book_id?: string;
    };
    analysis_contract?: {
      micro_features_eligible?: number | null;
      execution_cost_eligible?: number | null;
      entry_execution_cost_eligible?: number | null;
      realized_net_pnl_eligible?: number | null;
    };
  };
  source_manifest?: Record<string, unknown>;
  symbol?: string;
  collected_ts_s?: number;
  entry_price?: number;
  missing?: string[];
  bounce_from_low_ratio?: number | null;
  time_from_low_s?: number | null;
  confirm_delay_from_left_s?: number | null;
  confirm_hold_elapsed_ms?: number | null;
  sweep_reclaim_hit?: number | null;
  sweep_reclaim_quality?: number | null;
  aggressive_buy_5s_ratio?: number | null;
  aggressive_buy_60s_ratio?: number | null;
  cvd_notional_5s_usdt?: number | null;
  cvd_notional_60s_usdt?: number | null;
  cvd60_sign?: string | null;
  cvd60_positive_age_s?: number | null;
  cvd60_positive_age_censored?: number | null;
  cvd_slope_5s_vs_60s?: number | null;
  side_flip_count_60s?: number | null;
  max_sell_trade_share_60s?: number | null;
  sell_top5_share_60s?: number | null;
  reclaim_3s_ratio?: number | null;
  trap_hit_frame?: number | null;
  order_book_imbalance_top5_ratio?: number | null;
  spread_ratio?: number | null;
  oi?: number | null;
  oi_d15m?: number | null;
  oi_d5m?: number | null;
  funding_rate?: number | null;
  basis_ratio?: number | null;
  oi_to_mcap_ratio?: number | null;
  oi_to_circulating_supply_ratio?: number | null;
  oi_to_quote_vol_24h_ratio?: number | null;
  top_trader_account_ls_ratio?: number | null;
  top_trader_position_ls_ratio?: number | null;
  global_account_ls_ratio?: number | null;
  top_trader_account_ls_delta_24h?: number | null;
  top_trader_position_ls_delta_24h?: number | null;
  global_account_ls_delta_24h?: number | null;
  ls_account_vs_position_gap?: number | null;
  oi_change_24h_ratio?: number | null;
  funding_rate_delta_24h?: number | null;
  crowd_age_s?: number | null;
  input_valid?: number | null;
  invalid_reason?: string | null;
  stale_or_gap?: number | null;
  book_stale?: number | null;
  book_atomic?: number | null;
  book_source_stage?: string | null;
  wall_summary_valid?: number | null;
  wall_feature_version?: string | null;
  wall_bid_state?: string | null;
  wall_bid_episode_count?: number | null;
  wall_bid_pulled_notional_usdt?: number | null;
  wall_bid_eaten_notional_usdt?: number | null;
  wall_bid_mixed_notional_usdt?: number | null;
  wall_bid_eat_share?: number | null;
  wall_bid_replenish_count?: number | null;
  wall_bid_pulled_on_approach_count?: number | null;
  wall_nearest_bid_distance_ratio?: number | null;
  wall_nearest_bid_notional_usdt?: number | null;
  wall_nearest_bid_age_s?: number | null;
  valid_window_60s?: number | null;
  crash_latest_drop_24h?: number | null;
  crash_first_drop_24h?: number | null;
  eligibility_tier?: string | null;
  event_coverage_60s_ms?: number | null;
  event_coverage_300s_ms?: number | null;
  last_event_age_ms?: number | null;
  subscription_age_s?: number | null;
  max_gap_ms?: number | null;
  valid_windows_json?: string | null;
  sell_pressure_fading_60s_vs_300s_ratio?: number | null;
  aggressive_buy_notional_5s_usdt?: number | null;
  aggressive_sell_notional_5s_usdt?: number | null;
  aggressive_buy_notional_60s_usdt?: number | null;
  aggressive_sell_notional_60s_usdt?: number | null;
  trade_count_5s?: number | null;
  trade_count_60s?: number | null;
  bid_notional_top5_usdt?: number | null;
  ask_notional_top5_usdt?: number | null;
  order_book_imbalance_top20_ratio?: number | null;
  bid_notional_top20_usdt?: number | null;
  ask_notional_top20_usdt?: number | null;
  bid_top20_max_distance_ratio?: number | null;
  ask_top20_max_distance_ratio?: number | null;
  bid_level_count?: number | null;
  ask_level_count?: number | null;
  book_snapshot_id?: string | null;
  wall_scan_id?: string | null;
  book_source?: string | null;
  book_feature_version?: string | null;
  book_status?: string | null;
  crowd_bundle_id?: string | null;
  crowd_endpoints_complete?: number | null;
  crowd_all_required_complete_24h?: number | null;
  atr_pct?: number | null;
  snap_kind?: string | null;
  offset_s?: number | null;
  code_version?: string | null;
  config_hash?: string | null;
  collection_started_ts_s?: number | null;
  flow_read_schema?: string | null;
  oi_flow_window?: string | null;
  oi_flow_change?: number | null;
  oi_dir?: string | null;
  oi_vs_score_bar?: string | null;
  dump_1m?: string | null;
  rebound_5s?: string | null;
  rebound_vs_oi?: string | null;
  liq_vs_stop?: string | null;
  flow_summary_zh?: string | null;
  flow_limit_zh?: string | null;
  levels_schema?: string | null;
  support_price?: number | null;
  support_source?: string | null;
  support_dist_ratio?: number | null;
  resistance_price?: number | null;
  resistance_source?: string | null;
  resistance_dist_ratio?: number | null;
  range_pos_ratio?: number | null;
  levels_summary_zh?: string | null;
  levels_limit_zh?: string | null;
  episode_low?: number | null;
  episode_peak?: number | null;
  h24_max?: number | null;
  [key: string]: unknown;
}

export interface PaperShadowLivePosition {
  candidate_id: string;
  symbol: string;
  entry_price: number;
  current_price: number;
  pnl_pct: number;
  pnl_usdt?: number;
  margin_usdt?: number;
  leverage?: number;
  impact_score_A: number;
  b_final: number;
  opened_at: number;
  trailing_active: boolean;
  micro_snapshot?: PaperMicroSnapshot | null;
  micro_followups?: Record<string, PaperMicroSnapshot> | null;
}

export interface PaperShadowRecentOpen {
  candidate_id: string;
  symbol: string;
  entry_price: number;
  impact_score_A: number;
  b_final: number;
  opened_at: number;
  micro_snapshot?: PaperMicroSnapshot | null;
}

export interface PaperShadowRecentClose {
  candidate_id: string;
  symbol: string;
  entry_price: number;
  exit_price: number;
  pnl_pct: number;
  pnl_usdt: number;
  gross_pnl_return_ratio?: number | null;
  net_pnl_return_ratio?: number | null;
  net_pnl_usdt: number;
  fees_usdt: number;
  fill_source?: string;
  fill_model?: string;
  fill_fallback_used?: boolean;
  fill_book_snapshot_id?: string;
  reason?: string;
  hold_seconds?: number;
  impact_score_A?: number;
  b_final?: number;
  closed_at?: number;
  micro_snapshot?: PaperMicroSnapshot | null;
  micro_followups?: Record<string, PaperMicroSnapshot> | null;
  micro_exit_snapshot?: PaperMicroSnapshot | null;
  code_version?: string;
  config_hash?: string;
}

export interface PaperShadowRejectOutcome {
  candidate_id: string;
  symbol: string;
  reject_reason?: string;
  rejected_at?: number;
  completed_at?: number;
  return_60s_ratio?: number | null;
  return_60s_atr?: number | null;
  mfe_ratio?: number | null;
  mae_ratio?: number | null;
  coverage_ratio?: number | null;
  reject_snapshot?: PaperMicroSnapshot | null;
  outcome_snapshot?: PaperMicroSnapshot | null;
}

export interface PaperShadowSnapshot {
  schema?: string;
  cutover_ts_s?: number | null;
  health?: {
    collection_contract_version?: string;
    album_version?: string;
    previous_contract_version?: string;
    last_contract_reset_ts_s?: number | null;
    event_count?: number;
    event_kinds?: Record<string, number>;
    bar_1s_count?: number;
    bar_1s_trade_count?: number;
    bar_1s_connected_count?: number;
    bar_1s_zero_trade_count?: number;
    bar_1s_disconnected_count?: number;
    bar_1s_unobserved_count?: number;
    events_enqueued?: number;
    events_committed?: number;
    write_errors?: number;
    book_stale_count_recent?: number;
    book_missing_count_recent?: number;
    book_stale_rate_recent?: number | null;
    book_missing_rate_recent?: number | null;
    offset_abs_error_max_s_recent?: number | null;
    offset_abs_error_p50_s_recent?: number | null;
    offset_abs_error_p95_s_recent?: number | null;
    analysis_eligible_count_recent?: number;
    analysis_eligible_rate_recent?: number | null;
    analysis_exclusion_reasons_recent?: Record<string, number>;
    execution_evidence_status_recent?: Record<string, number>;
    missing_open_link_count?: number;
    orphan_open_link_count?: number;
    missing_reject_source_count?: number;
    orphan_reject_source_count?: number;
    cross_frame_fill_count?: number;
    fill_fallback_count?: number;
    fill_fallback_rate?: number | null;
    episode_status?: Record<string, number>;
    episode_restarted_count?: number;
    episode_completed_coverage_avg?: number | null;
    episode_max_missing_gap_s?: number;
    reject_outcome_completed_count?: number;
    group_status_recent?: Record<string, Record<string, number>>;
    group_complete_rate_recent?: Record<string, number | null>;
    research_writer_dropped?: number;
    research_writer_write_failures?: number;
    research_writer_last_error?: string;
    last_error?: string;
    jsonl_archived?: boolean;
  };
  enabled?: boolean;
  open_count?: number;
  path_count?: number;
  book_source?: string;
  max_positions?: number;
  margin_usdt?: number;
  positions: PaperShadowLivePosition[];
  recent_opens?: PaperShadowRecentOpen[];
  recent_closes?: PaperShadowRecentClose[];
  recent_reject_outcomes?: PaperShadowRejectOutcome[];
  close_count?: number;
  win_count?: number;
  net_win_count?: number;
  realized_pnl_usdt?: number;
  net_realized_pnl_usdt?: number;
}

/** 总览已平仓：实盘 OMS。不要把相册盈亏加进实盘。 */
export interface CloseBookRow {
  book: string;
  candidate_id?: string;
  symbol: string;
  entry_price?: number | null;
  exit_price?: number | null;
  pnl_pct?: number | null;
  pnl_usdt?: number | null;
  reason?: string;
  hold_seconds?: number | null;
  closed_at?: number | null;
  opened_at?: number | null;
}

export interface ManualHoldOrder {
  id: string;
  kind: "algo" | "plain" | string;
  side: string;
  type: string;
  stop_price: number | null;
  limit_price: number | null;
  amount: number | null;
  reduce_only?: boolean;
}

export interface ManualHoldItem {
  symbol: string;
  name: string;
  source: "env" | "extra" | "both" | "snapshot" | string;
  in_whitelist: boolean;
  status: "position" | "orders_only" | "idle" | string;
  side: string | null;
  contracts: number;
  entry: number | null;
  mark: number | null;
  notional: number;
  leverage: number | null;
  pnl_usdt: number | null;
  pnl_pct: number | null;
  liquidation_price: number | null;
  margin_mode?: "isolated" | "cross" | string | null;
  isolated_wallet_usdt?: number | null;
  has_stop_order: boolean | null;
  trail_enabled?: boolean;
  trail_active?: boolean;
  breakeven_on?: boolean;
  partial_close_done?: boolean;
  user_managed?: boolean;
  trail_stop?: number | null;
  orders_ok?: boolean;
  orders_error?: string | null;
  orders_incomplete?: boolean;
  order_count: number;
  orders_summary: string;
  conditional_orders: ManualHoldOrder[];
  open_orders: ManualHoldOrder[];
}

export interface ManualHoldTotals {
  whitelist: number;
  positions: number;
  orders_only: number;
  idle: number;
  notional: number;
  pnl_usdt: number;
  no_stop: number;
}

export interface ManualHoldResp {
  ok: boolean;
  source?: string;
  stale?: boolean;
  age_sec?: number | null;
  dry_run?: boolean;
  error?: string | null;
  note?: string | null;
  env_symbols: string[];
  extra_symbols: string[];
  r45_opened_symbols?: string[];
  r45_open_slots?: number;
  pnl_curve?: {
    points: {
      ts: number;
      kind?: string;
      symbol: string;
      name: string;
      price?: number;
      amount?: number;
      pnl_usdt: number;
      cum: number;
      adds: number;
    }[];
    count: number;
    realized_usdt: number;
  };
  whitelist: string[];
  items: ManualHoldItem[];
  totals: ManualHoldTotals;
  bot_managed?: boolean;
  trail_enabled?: boolean;
  hint?: string;
  actions?: {
    enabled?: boolean;
    add_notional_usdt?: number;
    add_notional_min?: number;
    add_notional_max?: number;
    step_notional_major_usdt?: number;
    step_notional_alt_usdt?: number;
    step_notional_majors?: string[];
    stop_pcts?: number[];
    add_margin_usdt?: number;
    add_margin_min?: number;
    add_margin_max?: number;
    confirm?: Record<string, string>;
    note?: string;
  };
}

export interface ManualHoldActionResp {
  ok: boolean;
  status?: string;
  id?: string;
  action?: string;
  symbol?: string;
  message?: string | null;
  error?: string | null;
}

export interface PositionsResp {
  ok?: boolean;
  source?: string;
  stale?: boolean;
  age_sec?: number | null;
  positions: LivePosition[] | Record<string, unknown>[];
  risk: Record<string, unknown>;
  sl_coverage?: { ok: number; total: number };
  error?: string | null;
  note?: string;
}

export interface Trade {
  strategy_id?: string;
  action: string;
  symbol: string;
  entry_price?: number;
  exit_price?: number;
  amount?: number;
  quantity_base?: number;
  cost_usdt?: number;
  margin_committed_usdt?: number;
  leverage?: number;
  pnl_pct?: number;
  pnl_usdt?: number;
  reason?: string;
  hold_seconds?: number;
  v4_score?: number;
  final_v5_score?: number;
  position_mult?: number;
  size_multiplier?: number;
  entry_type?: string;
  execution_method?: string;
  dry_run?: boolean;
  paper_trading?: boolean;
  ts?: number;
  event_ts_s?: number;
  ts_str?: string;
}

export interface MergedTrade {
  symbol: string;
  kind: string;
  opened_at?: number | null;
  closed_at?: number | null;
  opened_str?: string | null;
  closed_str?: string | null;
  entry_price?: number | null;
  exit_price?: number | null;
  pnl_pct?: number | null;
  pnl_usdt?: number | null;
  hold_seconds?: number | null;
  adds?: number;
  v4_score?: number | null;
  reason?: string;
  dry_run?: boolean;
  open?: boolean;
}

export interface TradesResp {
  ok?: boolean;
  trades: Trade[];
  merged?: MergedTrade[];
  stats?: Record<string, { count: number; wins: number; win_rate: number | null; realized: number }>;
  error?: string | null;
}

export interface RadarResp {
  ok: boolean;
  error?: string | null;
  dual_pool?: boolean;
  warmup_size?: number;
  crash_size?: number;
  watchlist_size?: number;
  radar_active?: boolean;
  radar_coin_count?: number;
  radar_last_alert?: string;
  warmup: Record<string, unknown>[];
  crash: Record<string, unknown>[];
  watchlist?: string[];
  pool_effective_config?: Record<string, unknown>;
  pool_shadow?: Record<string, unknown>;
  shadow_elastic?: Record<string, unknown>[];
  ts?: number;
}

export interface BreadthSeriesPoint {
  ts: number;
  down_count: number;
  sample_count?: number | null;
  down_ratio?: number | null;
  btc_24h_pct?: number | null;
  btc_last_price?: number | null;
}

export interface BreadthSeriesResp {
  ok: boolean;
  hours: number;
  points: BreadthSeriesPoint[];
  error?: string;
}

export interface HlHolder {
  rank: number | string;
  name: string;
  url: string;
  side: string;
  value: string;
  upnl: string;
  pnl: string;
  winrate: string;
  entry?: string;
  leverage?: string;
}

export interface HlCoin {
  coin: string;
  long_n: number;
  short_n: number;
  net: number;
  verdict: string;
  long_notional?: string;
  short_notional?: string;
  long_notional_n?: number | null;
  short_notional_n?: number | null;
  entry?: string;
  entry_n?: number | null;
  leverage?: string;
  leverage_n?: number | null;
  stale?: boolean;
  holders?: HlHolder[];
}

export interface HlPosition {
  coin: string;
  side: string;
  value: string;
  entry: string;
  leverage: string;
  upnl: string;
  liq_dist: string;
  equity_share: string;
  value_n?: number | null;
  entry_n?: number | null;
  leverage_n?: number | null;
  upnl_n?: number | null;
  liq_n?: number | null;
  share_n?: number | null;
}

export interface HlBook {
  address: string;
  name: string;
  url: string;
  rank: number | string;
  equity: string;
  positions: HlPosition[];
}

export interface HlAction {
  ts: string;
  ts_s?: number;
  name: string;
  url: string;
  action: string;
  coin: string;
  side: string;
  notional: string;
  notional_n?: number | null;
  price: string;
  price_n?: number | null;
  source?: string;
  leverage: string;
  leverage_n?: number | null;
}

export interface HlAlignment {
  coin: string;
  relation: string;
  smart: string;
  smart_stale?: boolean;
  smart_long_n: number;
  smart_short_n: number;
  smart_long: string;
  smart_short: string;
  smart_long_notional_n?: number | null;
  smart_short_notional_n?: number | null;
  whale: string;
  whale_long_n: number;
  whale_short_n: number;
  whale_long: string;
  whale_short: string;
  whale_long_notional_n?: number | null;
  whale_short_notional_n?: number | null;
  whale_top: string;
  whale_top_n?: number | null;
  share: string;
  share_n?: number | null;
}

export interface HlWhalePosition extends HlPosition {
  name: string;
  url: string;
}

export interface HlRow {
  rank: number;
  name: string;
  address: string;
  url: string;
  pnl: string;
  roi: string;
  account: string;
  winrate: string;
  pf: string;
  closed: string;
  orders_per_hour: string;
  orders_n?: number | null;
  days: string;
  selected: boolean;
  verdict: string;
  copy_pnl: string;
  copy_n?: number | null;
  pnl_n?: number | null;
  roi_n?: number | null;
  win_n?: number | null;
  pf_n?: number | null;
  closed_n?: number | null;
}

export interface HlReport {
  ready: boolean;
  error?: string;
  scored_at?: string;
  window?: string;
  metric?: string;
  total?: number;
  selected?: number;
  rows?: HlRow[];
  consensus?: { selected?: number; coins?: HlCoin[] };
  books?: HlBook[];
  actions?: HlAction[];
  alignment?: HlAlignment[];
  whales?: {
    updated_at?: string;
    accounts?: number;
    positions?: HlWhalePosition[];
    hlp?: {
      name?: string;
      equity?: string;
      net?: string;
      gross?: string;
      coins?: { coin: string; net: string; long: string; short: string }[];
    } | null;
  };
  skipped?: { bot?: number; vault?: number; looked?: number };
}
