"""Boundary diagnostics independent of the quote collector and trading gates."""
import time
import uuid


class ConfirmationDiagnostics:
    def __init__(self):
        self.run_epoch = uuid.uuid4().hex
        self.attempts = 0
        self.outcomes = dict(selected=0, skipped=0, unknown=0, error=0)
        self.last_attempt = None
        self.last_error = None
        self.legacy_fallbacks = 0
        self.fallback_reasons = {}

    def begin(self, symbol, candidate_id, decision_ms):
        self.attempts += 1
        return dict(attempt_id=f'{self.run_epoch}:attempt:{self.attempts}',
                    symbol=symbol, candidate_id=candidate_id, decision_ms=decision_ms,
                    run_epoch=self.run_epoch)

    def finish(self, attempt, status, reason, *, selected=False, fallback=False):
        self.outcomes[status] += 1
        self.last_attempt = dict(attempt, status=status, reason=reason,
                                 applied_action='allow' if selected else 'reject',
                                 legacy_fallback=fallback)
        if fallback:
            self.legacy_fallbacks += 1
            self.fallback_reasons[reason] = self.fallback_reasons.get(reason, 0) + 1
        if status == 'error':
            self.last_error = dict(self.last_attempt)

    def health(self):
        return dict(run_epoch=self.run_epoch, attempts=self.attempts,
                    outcomes=dict(self.outcomes), last_attempt=self.last_attempt,
                    last_error=self.last_error, legacy_fallbacks=self.legacy_fallbacks,
                    fallback_reasons=dict(self.fallback_reasons))


def confirmation_diagnostics(state):
    diagnostics = getattr(state, 'entry_opt_diagnostics', None)
    if diagnostics is None:
        diagnostics = ConfirmationDiagnostics()
        state.entry_opt_diagnostics = diagnostics
    return diagnostics


def confirmation_input_health(live, symbols, *, enabled, now_ms=None):
    """Read-only coverage of price inputs; no policy evaluation or order gate."""
    now_ms = int(time.time()*1000) if now_ms is None else now_ms
    symbols = set(symbols)
    result = dict(state='disabled', symbol_count=len(symbols), fresh_quotes=0,
                  valid_price_windows=0, ready_symbols=0, warming_symbols=0,
                  unavailable_reasons={},
                  computed_at_ms=now_ms)
    if not enabled:
        return result
    if live is None:
        return dict(result, state='unavailable')
    streams = live.quote_streams
    # This grace period only classifies diagnostics. It never authorizes a signal.
    connecting = 0 <= now_ms-live.created_at_ms < 30000 and not streams['connections']
    if not symbols:
        return dict(result, state='idle')
    if not streams['running']:
        return dict(result, state='warming' if connecting and not live.last_error else 'stopped')
    for symbol in symbols:
        item = live.series.get(symbol)
        evidence = live.price_snapshot(symbol, None, now_ms, allocate_sequence=False)['evidence']
        fresh = evidence['bid'] is not None
        asof = evidence.get('feature_asof_ms', evidence.get('data_asof_ms'))
        window = (evidence['price_quality'] == 'valid' and asof is not None
                  and 0 <= now_ms-asof <= live.config['feature_ttl_ms'])
        result['fresh_quotes'] += fresh
        result['valid_price_windows'] += window
        result['ready_symbols'] += fresh and window
        reasons = list(evidence.get('price_quality_reasons', []))
        if evidence['price_quality'] != 'valid' and not reasons:
            reasons.append('window_quality_unknown')
        if evidence['price_quality'] == 'valid' and not window:
            reasons.append('feature_expired')
        if not fresh:
            reasons.append('current_quote_unavailable')
        for reason in set(reasons):
            counts = result['unavailable_reasons']
            counts[reason] = counts.get(reason, 0) + 1
        # Missing quotes after a reconnect cannot remain "warming" indefinitely.
        start = item['started_ms'] if item else live.connected_at_ms
        result['warming_symbols'] += not (fresh and window) and 0 <= now_ms-start < 25000
    if result['ready_symbols'] == len(symbols):
        state = 'ready'
    elif result['ready_symbols'] + result['warming_symbols'] == len(symbols):
        state = 'warming'
    else:
        state = 'degraded'
    return dict(result, state=state)
