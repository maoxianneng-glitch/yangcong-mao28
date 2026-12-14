"""Only filters an existing R45 confirmation; never creates or delays a signal."""
from __future__ import annotations

from core.entry_opt_contract import number


def filter_confirmation(legacy: dict | None, evidence: dict, cfg: dict) -> list[dict]:
    if legacy is None or not legacy.get('ready_to_emit'):
        return []
    if legacy.get('strategy_id', 'r45') != 'r45' or legacy.get('setup_type') != 'double_bottom':
        raise ValueError('only native R45 double_bottom confirmations are supported')
    for key in ('decision_ms', 'input_cutoff_seq', 'run_epoch'):
        if evidence.get(key) != legacy.get(key):
            raise ValueError('confirmation/evidence mismatch: ' + key)
    now = legacy['decision_ms']
    feature_asof = evidence.get('feature_asof_ms', evidence.get('data_asof_ms'))
    quote_asof = evidence.get('quote_asof_ms')
    stale = (feature_asof is None or not 0 <= now-feature_asof <= cfg['feature_ttl_ms']
             or quote_asof is None or not 0 <= now-quote_asof <= cfg['quote_ttl_ms'])
    prev, recent, bid, ask, low = map(number, (evidence.get(k) for k in
                                      ['d_prev', 'd_recent', 'bid', 'ask', 'known_trade_low']))
    price_quality = evidence.get('price_quality', evidence.get('quality'))
    if (stale or price_quality != 'valid' or any(v is None for v in (prev, recent, bid, ask, low))
            or prev < 0 or recent < 0 or low <= 0 or bid <= 0 or ask < bid):
        price, reason = 'unknown', 'price_evidence_unavailable'
    elif prev > 0 and recent <= number(cfg['max_push_ratio'])*prev and bid >= low*(1+number(cfg['min_reclaim_ratio'])):
        price, reason = 'selected', ''
    else:
        price, reason = 'skipped', 'price_reaction_not_met'
    # Missing auxiliary data may fall back to an already-confirmed native R45.
    # Keep the raw result unknown; corrupt values/clocks are not missing data.
    invalid_reasons = {'invalid_prices', 'timestamp_future', 'receipt_out_of_order',
                       'source_out_of_order', 'history_source_mismatch'}
    fallback_eligible = (
        price == 'unknown' and price_quality in ('valid', 'unknown')
        and low is not None and low > 0
        and all(evidence.get(key) is None or value is not None
                for key, value in zip(('d_prev', 'd_recent', 'bid', 'ask'),
                                      (prev, recent, bid, ask)))
        and all(v is None or v >= 0 for v in (prev, recent))
        and all(v is None or v > 0 for v in (bid, ask))
        and (bid is None or ask is None or ask >= bid)
        and all(t is None or (type(t) is int and 0 <= t <= now)
                for t in (feature_asof, quote_asof))
        and not invalid_reasons.intersection(evidence.get('price_quality_reasons', [])))
    flow, flow_reason = price, reason
    if price == 'selected':
        sp, sr, floor = map(number, (evidence.get('sell_prev_usdt'), evidence.get('sell_recent_usdt'),
                                     cfg.get('min_recent_sell_usdt')))
        if (evidence.get('flow_quality', evidence.get('quality')) != 'valid'
                or any(v is None for v in (sp, sr, floor)) or sp <= 0 or sr < 0 or floor <= 0):
            flow, flow_reason = 'unknown', 'sell_evidence_or_calibration_unavailable'
        elif sr < sp*number(cfg['min_sell_ratio']) or sr < floor:
            flow, flow_reason = 'skipped', 'sell_amount_not_met'
    common = {key: legacy[key] for key in ('decision_id', 'candidate_id', 'decision_ms', 'input_cutoff_seq', 'run_epoch')}
    return [dict(common, model_id=model, status=status, reason=why,
                 data_fallback_eligible=fallback_eligible if model == 'QUALITY_PRICE' else False)
            for model, status, why in [('QUALITY_PRICE', price, reason),
                                       ('QUALITY_PRICE_FLOW', flow, flow_reason)]]
