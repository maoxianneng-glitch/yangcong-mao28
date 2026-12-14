"""Confirmation audit records, isolated from signal routing and order state."""
from core.entry_opt_contract import SCOPE
from core.entry_opt_evidence import continuation_audit_evidence
from core.research import config_hash, current_code_version


def confirmation_identity(cfg):
    return dict(scope_id=SCOPE, strategy_id='r45', code_version=current_code_version(),
                config_hash_schema='trading_cfg_v1', config_hash=config_hash(cfg, 'r45'))


def continuation_record(cfg, live, *, symbol, candidate_id, trade_ts, decision_ms,
                        signal_price, known_trade_low, legacy_result, metrics,
                        price_snapshot=None, price_error=None):
    evidence = continuation_audit_evidence(metrics, decision_ms=decision_ms,
        source_trade_ms=trade_ts*1000, signal_price=signal_price,
        known_trade_low=known_trade_low,
        reclaim_ratio=getattr(cfg, 'live_confirmation_reclaim_ratio', .002),
        max_age_ms=getattr(cfg, 'dq_max_stale_ms', 8000))
    seq = live._next()
    return dict(confirmation_identity(cfg), record_id=f'{live.run_epoch}:gate:{seq}',
                kind='CONTINUATION_GATE_AUDIT', candidate_id=candidate_id, symbol=symbol,
                source_event_ts_s=trade_ts, input_cutoff_seq=seq,
                decision_ms=decision_ms, run_epoch=live.run_epoch,
                legacy_raw_result=dict(legacy_result), research_quality=evidence['quality'],
                quality_reason=evidence['quality_reason'], continuation_evidence=evidence,
                price_snapshot=price_snapshot, price_snapshot_error=price_error)


def confirmation_record(snapshot, cfg, *, symbol, trade_ts, signal_price, policy, selected,
                        attempt_id=None, fallback=False):
    # Build a new envelope; never change the filter's evidence or decision object.
    return dict(snapshot, **confirmation_identity(cfg),
                record_id=snapshot['legacy']['decision_id'], kind='LIVE_CONFIRMATION_FILTER',
                policy=policy, applied_action='allow' if selected else 'reject',
                routing_mode='legacy_data_fallback' if fallback else 'price_filter',
                legacy_fallback=fallback,
                source_event_ts_s=trade_ts, signal_price=signal_price, symbol=symbol,
                attempt_id=attempt_id)


def confirmation_failure_record(attempt, cfg, *, trade_ts, signal_price, policy, reason):
    """No invented input cutoff, evidence or successful policy calculation."""
    return dict(confirmation_identity(cfg), **attempt,
                record_id=attempt['attempt_id'], kind='LIVE_CONFIRMATION_FILTER',
                policy=policy, applied_action='reject', status='error', reason=reason,
                input_cutoff_seq=None, evidence=None, inputs=[],
                source_event_ts_s=trade_ts, signal_price=signal_price)
