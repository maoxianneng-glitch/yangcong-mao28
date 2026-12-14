export type TraderPlatform = "hl" | "binance";

export interface TraderWatch {
  platform: TraderPlatform;
  id: string;
  status: "watch" | "blocked";
  alias: string;
  tags: string[];
  note: string;
  pinned: boolean;
}

export interface TradeWindow {
  complete: boolean;
  trades: number;
  priced_trades: number;
  net: number | null;
  drawdown: number | null;
  profit_factor: number | null;
  largest_win_share: number | null;
  adverse_add_share: number | null;
  top_profit_coin?: { symbol: string; share: number };
  curve?: [time: number, cumulative: number][];
}

export interface TraderProfile {
  platform: TraderPlatform;
  id: string;
  name: string;
  classification: "待核验" | "待观察" | "已验证";
  automation: { label: string; days: number }[];
  behavior_hints: { label: string; days: number }[];
  whale: boolean;
  equity?: number | null;
  aum?: number | null;
  gross_notional?: number | null;
  long_notional?: number | null;
  short_notional?: number | null;
  selected_at?: number | null;
  updated_at?: number;
  visible_orders?: number;
  action_coverage?: string;
  windows?: Partial<Record<30 | 90, TradeWindow>>;
  review_reasons?: string[];
  admission?: {
    selected_at: number;
    recorded_at: number;
    rules: string;
    snapshot: { windows: Partial<Record<30 | 90, TradeWindow>> } | null;
  };
  forward?: TradeWindow | null;
  published?: Partial<Record<30 | 90, { pnl: number | null; roi: number | null; max_drawdown: number | null }>>;
}

export interface TraderEvent {
  id: string;
  trader_id: string;
  name: string;
  platform: TraderPlatform;
  coin: string;
  action: string;
  time: number;
  price: number;
  notional: number;
  source_id?: string;
  observed_at?: number | null;
  price_kind: "fill" | "order_average" | "position_close_average";
  followed: boolean;
  whale: boolean;
  smart: boolean;
  automated: boolean;
}

export interface ResearchSourceStatus {
  ok: boolean;
  updated_at?: number;
  attempt_at?: number;
  error?: string | null;
}

export interface MarketFlow {
  symbol: string;
  long: number;
  short: number;
  time: number;
}

export interface TraderResearch {
  ok: boolean;
  profiles: TraderProfile[];
  watchlist: TraderWatch[];
  status: Partial<Record<TraderPlatform | "binance_flow", ResearchSourceStatus>>;
  market_flow: MarketFlow[];
}

export interface TraderActivity {
  ok: boolean;
  events: TraderEvent[];
  counts?: Record<string, number>;
}

export interface TraderCandle {
  time: number;
  open: number;
  high: number;
  low: number;
  close: number;
}

export interface TraderRadar extends TraderActivity {
  market: string;
  watch_names: string[];
  as_of: number;
  candles: TraderCandle[];
  status: Partial<Record<TraderPlatform | "candles" | "binance_flow", ResearchSourceStatus>>;
  market_flow: MarketFlow[];
}

export interface TraderWindow extends TraderActivity {
  markers: { time: number; count: number; accounts: number }[];
  total: number;
  next_offset: number | null;
  coverage: { trader_id: string; platform: TraderPlatform; name: string; coverage: string; checked_at?: number;
    gap_at?: number | null; first_record?: number; last_record?: number; records?: number }[];
  hl_stream: { ok: boolean; updated_at: number; accounts?: number; error?: string } | null;
}

export interface TraderReplay {
  ok: boolean;
  state: string;
  observed_at?: number;
  anchor?: number;
  accounts?: number;
  market?: string;
  results: {
    minutes: number;
    status: string;
    move: number | null;
    directional: number | null;
    baseline: number | null;
    samples: number;
  }[];
}
