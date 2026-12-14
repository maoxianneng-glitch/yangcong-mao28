"""Causal, closed-window evidence; unknown data never becomes a zero."""
from __future__ import annotations

import json

from core.entry_opt_contract import decimal_text as txt, freeze_inputs, number


def classify_continuation_evidence(buy60_usdt, sell60_usdt, change5_ratio,
                                   change60_ratio, local_reclaim,
                                   basis_comparable, quality) -> dict:
    buy, sell, p5, p60 = map(number, (buy60_usdt, sell60_usdt, change5_ratio, change60_ratio))
    valid = (basis_comparable and quality == 'valid' and buy is not None
             and sell is not None and buy >= 0 and sell >= 0 and buy + sell > 0)
    cvd = buy - sell if valid else None
    return dict(cvd60_usdt=txt(cvd), buy60_ratio=txt(buy/(buy+sell)) if valid else None,
                dedup_status=('basis_mismatch' if not basis_comparable else
                              'same_direction_fact' if valid else 'unknown'),
                legacy_predicate_hit=(p5 < 0 and p60 < 0 and cvd < 0
                                      if valid and p5 is not None and p60 is not None else None),
                local_reclaim=local_reclaim, quality=quality)


def continuation_audit_evidence(metrics, *, decision_ms, source_trade_ms,
                                signal_price, known_trade_low, reclaim_ratio,
                                max_age_ms):
    """Research only: prove common basis from one native observer frame.

    Observer validity describes the observed stream, not proof of every exchange
    packet. A queue-only fallback cannot establish that contract and stays unknown.
    """
    metrics = metrics if isinstance(metrics, dict) else {}
    frame = metrics.get('_frame')
    frame = frame if isinstance(frame, dict) else {}
    try:
        windows = json.loads(frame.get('valid_windows_json') or '{}')
    except (ValueError, TypeError):
        windows = {}
    if not isinstance(windows, dict):
        windows = {}
    end = number(frame.get('frame_end_ts_ms'))
    recorded = number(frame.get('recorded_ts_s'))
    buy, sell = number(frame.get('aggressive_buy_notional_60s_usdt')), number(frame.get('aggressive_sell_notional_60s_usdt'))
    counts = [number(frame.get(k)) for k in ('trade_count_60s', 'buy_trade_count_60s', 'sell_trade_count_60s')]
    counts_ok = all(v is not None and v >= 0 and v == int(v) for v in counts)
    unknown_count = int(counts[0]-counts[1]-counts[2]) if counts_ok else None
    native = (metrics.get('source') == 'microstructure'
              and frame.get('feature_version') == 'microstructure_v2'
              and str(frame.get('symbol', '')).endswith('/USDT:USDT'))
    basis = dict(contract='continuation_same_frame_v1', source=metrics.get('source'),
                 window_basis='event_calendar_seconds', notional_unit='USDT' if native else None,
                 aggressor_side_source='normalized_trade.side' if native else None,
                 data_cutoff_ms=int(end) if end is not None else None,
                 window_start_ms=(int(end)//1000-59)*1000 if end is not None else None,
                 unknown_side_trade_count=unknown_count,
                 quality_basis='observer_valid_windows_5s_60s',
                 exchange_packet_completeness=None)
    reason = ''
    if not native:
        reason = 'source_metadata_unavailable'
    elif not windows.get('60s') or not windows.get('5s') or not frame.get('stream_connected'):
        reason = 'micro_window_invalid'
    elif (end is None or recorded is None or number(metrics.get('frame_end_ts_ms')) != end
          or end > decision_ms or int(recorded*1000) > decision_ms):
        reason = 'cutoff_missing_mismatch_or_future'
    elif max_age_ms <= 0 or not 0 <= decision_ms-end <= max_age_ms:
        reason = 'micro_frame_stale'
    elif not counts_ok or unknown_count is None or unknown_count < 0:
        reason = 'direction_metadata_unavailable'
    elif unknown_count:
        reason = 'unknown_trade_direction'
    elif any(v is None or v < 0 for v in (buy, sell)) or buy+sell <= 0:
        reason = 'flow_amount_invalid_or_empty'
    elif any(number(metrics.get(key)) is None or number(metrics.get(key)) != number(frame.get(key))
             for key in ('price_change_5s_ratio', 'price_change_60s_ratio', 'cvd_notional_60s_usdt')):
        reason = 'frame_metric_mismatch'
    price, low, ratio = map(number, (signal_price, known_trade_low, reclaim_ratio))
    trade_ms = number(source_trade_ms)
    local = None
    if (price is not None and price > 0 and low is not None and low > 0
            and ratio is not None and 0 < ratio < 1 and trade_ms is not None
            and 0 <= decision_ms-trade_ms <= max_age_ms):
        local = price >= low*(1+ratio)
    quality = 'unknown' if reason else 'valid'
    result = classify_continuation_evidence(buy, sell,
        frame.get('price_change_5s_ratio'), frame.get('price_change_60s_ratio'),
        local, native, quality)
    result.update(basis=basis, quality_reason=reason,
                  local_reclaim_basis='signal_trade_vs_known_episode_low',
                  known_trade_low=txt(low), signal_price=txt(price),
                  local_reclaim_min_ratio=txt(ratio))
    return result


def build_evidence(raw: list[dict], cutoff_seq: int, cfg: dict) -> dict:
    # Validate identity before excluding late rows; no cross-epoch contamination.
    freeze_inputs(raw, cutoff_seq)
    decision = cfg['decision_ms']
    epoch = cfg['run_epoch']
    rows = [r for r in raw if r['ingest_seq'] <= cutoff_seq
            and r['available_at_ms'] <= decision and r['run_epoch'] == epoch]
    if any(r['run_epoch'] != epoch for r in raw if r['ingest_seq'] <= cutoff_seq):
        raise ValueError('evidence epoch mismatch')
    bar_ms, width = cfg['feature_bar_ms'], cfg['reaction_window_ms']
    history_source = cfg.get('history_source')
    end = decision // bar_ms * bar_ms
    bars = {r['start_ms']: r for r in rows if r['kind'] == 'bar'
            and r['end_ms'] <= end and r['end_ms'] - r['start_ms'] == bar_ms}

    def window(start):
        found = [bars.get(t) for t in range(start, start+width, bar_ms)]
        if not found or any(r is None for r in found):
            return None, None, 'unknown', 'unknown'
        mids = [number(r.get('mid_low')) for r in found]
        opening = number(found[0].get('mid_open'))
        price_ok = (all(r.get('price_quality') == 'valid'
                        and (history_source is None or r.get('history_source') == history_source) for r in found)
                    and opening is not None and opening > 0
                    and all(v is not None and v > 0 for v in mids))
        sells = [number(r.get('sell_usdt')) for r in found]
        flow_ok = (all(r.get('flow_quality') == 'valid' for r in found)
                   and all(v is not None and v >= 0 for v in sells))
        return (max(number(0), (opening-min(mids))/opening) if price_ok else None,
                sum(sells) if flow_ok else None,
                'valid' if price_ok else 'unknown', 'valid' if flow_ok else 'unknown')

    prev, sp, pp, fp = window(end-2*width)
    recent, sr, pr, fr = window(end-width)
    quotes = [r for r in rows if r['kind'] == 'quote' and r.get('quality') == 'valid'
              and 0 <= decision-r['data_asof_ms'] <= cfg['quote_ttl_ms']]
    quote = max(quotes, key=lambda r: r['ingest_seq']) if quotes else {}
    last_bar = bars.get(end-bar_ms) or {}
    asof = last_bar.get('data_asof_ms', end)
    # Keep the actual quote observation timestamp. A separately captured proof
    # may certify the *window* through its end; recomputation cannot renew it.
    coverage = last_bar.get('observation_end_ms')
    proof_received = last_bar.get('coverage_received_ms')
    proof_source = last_bar.get('coverage_source_ts_ms')
    proof_seq = last_bar.get('coverage_ingest_seq')
    proof_start = last_bar.get('coverage_start_ms')
    depth_history = history_source == 'binance_usdm_diff_depth_mid_v1'
    proof_contract = 'binance_depth_sequence_v1' if depth_history else 'bookticker_packet_v1'
    proof_ttl = cfg['feature_ttl_ms'] if depth_history else cfg['quote_ttl_ms']
    covered = (last_bar.get('coverage_contract') == proof_contract
               and last_bar.get('packet_capture') is True
               and last_bar.get('price_quality') == 'valid'
               and coverage == end and type(coverage) is int
               and type(proof_received) is int and type(proof_source) is int
               and type(proof_seq) is int and type(proof_start) is int
               and proof_start <= last_bar['start_ms']
               and 0 < proof_seq <= cutoff_seq
               and coverage <= proof_source <= proof_received <= decision
               and proof_received <= last_bar['available_at_ms']
               and proof_received-coverage <= proof_ttl
               and (not depth_history or (type(last_bar.get('coverage_update_id')) is int
                                          and last_bar['coverage_update_id'] > 0
                                          and bool(last_bar.get('depth_generation'))
                                          and last_bar.get('coverage_depth_generation') == last_bar['depth_generation'])))
    reasons = set()
    for t in range(end-2*width, end, bar_ms):
        bar = bars.get(t)
        if bar is None:
            reasons.add('closed_bar_missing')
        elif bar.get('price_quality') != 'valid':
            reasons.add(bar.get('input_fault_reason') or bar.get('price_quality_reason')
                        or 'window_quality_unknown')
        elif history_source is not None and bar.get('history_source') != history_source:
            reasons.add('history_source_mismatch')
    depth_samples = [r for r in rows if r['kind'] == 'depth_sample' and r.get('source_id') == history_source]
    depth_sample = max(depth_samples, key=lambda r: r['ingest_seq']) if depth_samples else {}
    depth_asof = depth_sample.get('data_asof_ms')
    depth_fresh = not depth_history or (depth_asof is not None and 0 <= decision-depth_asof <= cfg['quote_ttl_ms'])
    generations = {bars[t].get('depth_generation') for t in range(end-2*width, end, bar_ms) if t in bars}
    generation_ok = not depth_history or (len(generations) == 1
                      and depth_sample.get('depth_generation') in generations
                      and depth_sample.get('depth_generation') is not None)
    if not generation_ok:
        reasons.add('depth_generation_mismatch')
    if not depth_fresh:
        reasons.add('depth_source_unavailable')
    window_slots = [bars.get(t) for t in range(end-2*width, end, bar_ms)]
    missing_ms = sum(bar_ms for bar in window_slots if bar is None)
    invalid_ms = sum(bar_ms for bar in window_slots
                     if bar is not None and (bar.get('price_quality') != 'valid'
                         or (history_source is not None and bar.get('history_source') != history_source)))
    return dict(run_epoch=epoch, decision_ms=decision, input_cutoff_seq=cutoff_seq,
                quality='valid' if pp == pr == fp == fr == 'valid' and depth_fresh and generation_ok else 'unknown',
                price_quality='valid' if pp == pr == 'valid' and depth_fresh and generation_ok else 'unknown',
                flow_quality='valid' if fp == fr == 'valid' else 'unknown',
                data_asof_ms=asof, quote_asof_ms=quote.get('data_asof_ms'),
                feature_asof_ms=coverage if covered else asof,
                feature_clock_basis=(('verified_depth_window_end' if depth_history else 'verified_window_end')
                                     if covered else 'last_quote_observation'),
                window_end_ms=end, price_quality_reasons=sorted(reasons),
                price_window_start_ms=end-2*width, price_window_required_ms=2*width,
                price_window_missing_ms=missing_ms, price_window_invalid_ms=invalid_ms,
                history_source=history_source or 'binance_usdm_bookTicker', depth_asof_ms=depth_asof,
                d_prev=txt(prev), d_recent=txt(recent), sell_prev_usdt=txt(sp),
                sell_recent_usdt=txt(sr), bid=quote.get('bid'), ask=quote.get('ask'),
                known_trade_low=cfg.get('known_trade_low'))
