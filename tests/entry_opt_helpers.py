"""Shared offline confirmation fixtures; never constructs an account client."""
from decimal import Decimal
from unittest.mock import Mock, patch

from core.config import Config
from core.engine import CoinEngine
from core.entry_opt_live import LiveEntryFilter
from core.models import EngineStatus
from core.state import AppState

SYMBOL = 'AAA/USDT:USDT'


def feed_price_reaction(live, symbol='A', until_ms=22000, boundary_prices=()):
    for t in range(0, until_ms+1, 100):
        mid = Decimal('100') if t % 10000 == 0 else Decimal('99' if t < 10000 else '99.8')
        if t >= 20000:
            mid = Decimal('100.4')
        live.ingest_quote(symbol, str(mid-Decimal('.01')), str(mid+Decimal('.01')), t, t)
        if t == 10000:
            for value in boundary_prices:
                mid = Decimal(str(value))
                live.ingest_quote(symbol, str(mid-Decimal('.01')), str(mid+Decimal('.01')), t, t)


def confirmation_engine(policy='QUALITY_PRICE', valid=True):
    cfg = Config()
    cfg.live_confirmation_policy = policy
    cfg.double_bottom_5m_enabled = False
    cfg.btc_r45_assist_enabled = False
    cfg.market_regime_enabled = False
    cfg.live_abs_use_amp_strict = False
    state = AppState()
    state.research_candidate_ids[SYMBOL] = 'cid'
    live = LiveEntryFilter(cfg, run_epoch='test')
    if valid:
        feed_price_reaction(live, SYMBOL)
    state.entry_opt_filter, state.entry_opt_writer = live, Mock()
    eng = CoinEngine(SYMBOL, cfg, state)
    eng.es.anchor_price = eng.es.episode_low = 100
    eng.es.left_vol = 1000
    eng.es.status = EngineStatus.RIGHT_FOOT
    eng.es._shadow_impact_A = 5
    eng.es._shadow_b_core = 0.5
    eng._research_stage = Mock()
    eng._record_research = Mock()
    eng._micro_capture = Mock()
    eng._shadow_flush_on_emit = Mock()
    eng._live_amp_for_gate = Mock(return_value=0)
    eng._data_quality_reason = Mock()
    eng._continuation_risk_should_block = Mock(return_value=False)
    eng._micro_flow_gates_should_block = Mock()
    eng._entry_quality_should_block = Mock(return_value=False)
    eng._followup_range_should_block = Mock(return_value=False)
    eng._reentry_drop_should_block = Mock(return_value=False)
    eng._rollback_strict_candidate = Mock()
    return eng


def emit_confirmation(eng):
    with patch('core.engine.now_ts', return_value=22), \
         patch('core.live_micro.freeze_live_gate_snapshot', return_value={}), \
         patch('core.live_micro.freeze_live_signal_snapshot', return_value={}), \
         patch('core.live_micro.enqueue_live_signal_snapshot'), \
         patch('core.engine.log.trade', create=True):
        eng._emit_signal(100.4, 21.9, entry_type='W底')
