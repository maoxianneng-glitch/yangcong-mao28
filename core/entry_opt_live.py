"""Live price filtering at the original confirmation boundary.

Quotes and sequenced depth share a dedicated public client. Depth restoration
uses budgeted public snapshots; no account, order or protection operations are
performed. Windows follow receipt time; no snapshot backfills historical bars.
"""
from __future__ import annotations

import asyncio
import copy
import time
import uuid
from collections import deque

from core.entry_opt_contract import number, decimal_text as txt
from core.entry_opt_evidence import build_evidence
from core.entry_opt_policy import filter_confirmation
from core.entry_opt_quotes import BinanceQuoteSubscriptions
from core.entry_opt_depth import DEPTH_SOURCE, DepthSupervisor
from services.logger import get_logger

log = get_logger('confirmation_quotes')

BAR_MS = 5000
QUOTE_TTL_MS = 1500


def live_filter_config(cfg):
    policy = getattr(cfg, 'live_confirmation_policy', 'LEGACY')
    if policy not in ('LEGACY', 'QUALITY_PRICE'):
        raise ValueError('live confirmation supports LEGACY or QUALITY_PRICE; flow floor is uncalibrated')
    push = number(getattr(cfg, 'live_confirmation_max_push_ratio', 0.5))
    reclaim = number(getattr(cfg, 'live_confirmation_reclaim_ratio', 0.002))
    if push is None or not 0 < push <= 1 or reclaim is None or not 0 < reclaim < 1:
        raise ValueError('invalid live confirmation price ratios')
    return dict(max_push_ratio=txt(push), min_reclaim_ratio=txt(reclaim),
                min_sell_ratio='0.5', min_recent_sell_usdt=None,
                feature_ttl_ms=5000, quote_ttl_ms=QUOTE_TTL_MS,
                feature_bar_ms=BAR_MS, reaction_window_ms=10000)


class LiveEntryFilter:
    def __init__(self, cfg, *, run_epoch=None, depth_history=False):
        self.config = live_filter_config(cfg)
        self.depth_history = depth_history
        if depth_history:
            self.config['history_source'] = DEPTH_SOURCE
        self.bbo_quotes = {}
        self.bbo_clocks = {}
        self.snapshot_budget = self.depth_supervisor = None
        self.run_epoch = run_epoch or uuid.uuid4().hex
        self.seq = 0
        self.series = {}
        self.last_error = ''
        self.created_at_ms = int(time.time()*1000)
        self.connected_at_ms = self.created_at_ms
        self.counts = dict(selected=0, skipped=0, unknown=0)
        self.last_decision = None
        self.input_faults = {}
        self.fault_counts = {}
        self.quote_streams = dict(connections=0, membership_changes=0,
                                 active_symbols=0, running=False, resets=0,
                                 last_reset_reason='', last_reset_ms=None,
                                 faults=0, close_errors=0, ingress_mode='not_started',
                                 ingress_packets=0, ingress_errors=0, consumer_notifications=0)

    def health(self):
        return dict(run_epoch=self.run_epoch, tracked_symbol_count=len(self.series),
                    last_error=self.last_error, counts=dict(self.counts),
                    last_decision=self.last_decision, quote_streams=dict(self.quote_streams),
                    history_source=self.config.get('history_source', 'binance_usdm_bookTicker'),
                    depth=self.depth_supervisor.health() if self.depth_supervisor else None,
                    input_fault_counts=dict(self.fault_counts))

    def _next(self):
        self.seq += 1
        return self.seq

    def reset_quotes(self, reason='reset'):
        # A genuine reconnect never stitches a successful path.
        self.series.clear()
        self.bbo_quotes.clear()
        self.bbo_clocks.clear()
        self.quote_streams['resets'] += 1
        self.quote_streams['last_reset_reason'] = reason
        self.quote_streams['last_reset_ms'] = int(time.time()*1000)

    def remove_symbol(self, symbol):
        self.series.pop(symbol, None)
        self.bbo_quotes.pop(symbol, None)
        self.bbo_clocks.pop(symbol, None)
        self.input_faults.pop(symbol, None)

    def _invalidate_symbol(self, symbol, reason, received_ms, source_ms):
        self.fault_counts[reason] = self.fault_counts.get(reason, 0) + 1
        self.input_faults[symbol] = dict(reason=reason, received_ms=received_ms,
                                        source_ms=source_ms, ingest_seq=self._next())
        item = self.series.get(symbol)
        if item is not None:
            # Preserve causal evidence. The current bar and quote become unknown;
            # no later good packet may heal this observed hole in the same bar.
            self._advance(item, max(received_ms, item['received_ms']))
            item['bar'].update(price_quality='unknown', input_fault=True, input_fault_reason=reason)
            item['quote'] = None
            item['packet_continuity_start_ms'] = None
        return False

    def input_diagnostics(self, symbol, decision_ms):
        fault = self.input_faults.get(symbol)
        reset_ms = self.quote_streams['last_reset_ms']
        return dict(last_fault=(dict(fault) if fault and fault['received_ms'] <= decision_ms else None),
                    last_reset=(dict(reason=self.quote_streams['last_reset_reason'], at_ms=reset_ms)
                                if reset_ms is not None and reset_ms <= decision_ms else None))

    def _new_bar(self, start, quote, sequence_covered=False):
        valid = bool(quote and (sequence_covered or 0 <= start-quote['data_asof_ms'] <= QUOTE_TTL_MS))
        mid = txt((number(quote['bid'])+number(quote['ask']))/2) if valid else None
        return dict(kind='bar', run_epoch=self.run_epoch, start_ms=start,
                    end_ms=start+BAR_MS, mid_open=mid, mid_low=mid,
                    quote_count=0,
                    price_quality='valid' if valid else 'unknown',
                    price_quality_reason='' if valid else 'opening_quote_unavailable',
                    packet_capture=bool(quote and quote.get('packet_observed')),
                    depth_generation=quote.get('depth_generation') if quote else None,
                    history_source=self.config.get('history_source', 'binance_usdm_bookTicker'),
                    sell_usdt=None, flow_quality='unknown')

    def _advance(self, item, now, next_seq=None, *, sequence_covered=False):
        next_seq = next_seq or self._next
        target = now//BAR_MS*BAR_MS
        # Missing intervals are explicitly unknown, with bounded work on long gaps.
        if target-item['bar']['start_ms'] > BAR_MS*8:
            item['bars'].clear()
            item['bar'] = self._new_bar(target, None)
        while item['bar']['start_ms'] < target:
            bar = item['bar']
            quote = item['quote']
            if not quote or (not sequence_covered and not 0 <= bar['end_ms']-quote['data_asof_ms'] <= QUOTE_TTL_MS):
                bar['price_quality'] = 'unknown'
                bar['price_quality_reason'] = 'closing_quote_unavailable'
            bar.update(ingest_seq=next_seq(), available_at_ms=now,
                       data_asof_ms=quote['data_asof_ms'] if quote else None)
            item['bars'].append(dict(bar))
            item['bar'] = self._new_bar(bar['end_ms'], quote, sequence_covered)

    def _certify_closed_bars(self, item, quote):
        """A later *received* packet can certify a boundary, never invent a tick.

        The existing bounded-gap checks still apply. A healthy socket alone,
        a health calculation or a consumer notification supplies no coverage.
        Source and receipt must both have reached the closed boundary; all
        packets since its opening must have traversed the synchronous ingress.
        """
        start = item.get('packet_continuity_start_ms')
        if start is None or not quote.get('packet_observed'):
            return
        depth = quote['source_id'] == DEPTH_SOURCE
        proof_ttl = self.config['feature_ttl_ms'] if depth else QUOTE_TTL_MS
        for bar in item['bars']:
            end = bar['end_ms']
            if (bar.get('observation_end_ms') is not None
                    or bar['price_quality'] != 'valid' or not bar.get('packet_capture')
                    or (depth and bar.get('depth_generation') != quote.get('depth_generation'))
                    or start > bar['start_ms']
                    or not end <= quote['data_asof_ms'] <= quote['available_at_ms']
                    or not 0 <= quote['available_at_ms']-end <= proof_ttl):
                continue
            # A proof added now gets its own availability and sequence. Earlier
            # frozen decisions cannot acquire it by replaying the old cutoff.
            bar.update(observation_end_ms=end, coverage_contract=('binance_depth_sequence_v1' if depth
                                                                 else 'bookticker_packet_v1'),
                       coverage_update_id=quote.get('depth_update_id'),
                       coverage_depth_generation=quote.get('depth_generation'),
                       coverage_start_ms=start, coverage_source_ts_ms=quote['data_asof_ms'],
                       coverage_received_ms=quote['available_at_ms'],
                       coverage_ingest_seq=quote['ingest_seq'],
                       available_at_ms=quote['available_at_ms'], ingest_seq=self._next())

    def invalidate_depth(self, symbol, reason):
        self.series.pop(symbol, None)
        self.fault_counts[reason] = self.fault_counts.get(reason, 0)+1
        self.input_faults[symbol] = dict(reason=reason, received_ms=int(time.time()*1000),
                                        source_ms=None, ingest_seq=self._next())

    def _ingest_bbo(self, symbol, bid, ask, source_ms, received_ms):
        bid, ask = number(bid), number(ask)
        previous = self.bbo_clocks.get(symbol)
        reason = None
        if bid is None or ask is None or bid <= 0 or ask < bid:
            reason = 'invalid_prices'
        elif type(source_ms) is not int or not 0 <= received_ms-source_ms <= QUOTE_TTL_MS:
            reason = 'quote_timestamp_unavailable'
        elif previous and (source_ms < previous[0] or received_ms < previous[1]):
            reason = 'quote_out_of_order'
        if reason:
            self.bbo_quotes.pop(symbol, None)
            self.fault_counts[reason] = self.fault_counts.get(reason, 0)+1
            return False
        self.bbo_clocks[symbol] = (source_ms, received_ms)
        self.bbo_quotes[symbol] = dict(kind='quote', run_epoch=self.run_epoch, ingest_seq=self._next(),
            available_at_ms=received_ms, data_asof_ms=source_ms, source_ts_ms=source_ms,
            received_at_ms=received_ms, source_id='binance_usdm_bookTicker', quality='valid',
            bid=txt(bid), ask=txt(ask))
        return True

    def ingest_depth_sample(self, symbol, bid, ask, source_ms, received_ms, update_id, *, generation='offline'):
        if not self.depth_history:
            raise ValueError('depth history not selected')
        previous = self.series.get(symbol, {}).get('quote')
        if previous and previous.get('depth_generation') != generation:
            self.invalidate_depth(symbol, 'depth_generation_changed')
            previous = None
        if previous and update_id <= previous['depth_update_id']:
            return False
        return self.ingest_quote(symbol, bid, ask, source_ms, received_ms,
                                 packet_observed=True, _depth_id=update_id, _depth_generation=generation)

    def ingest_quote(self, symbol, bid, ask, source_ms, received_ms, *, packet_observed=False,
                     _depth_id=None, _depth_generation=None):
        if self.depth_history and _depth_id is None:
            return self._ingest_bbo(symbol, bid, ask, source_ms, received_ms)
        bid, ask = number(bid), number(ask)
        if bid is None or ask is None or bid <= 0 or ask < bid:
            return self._invalidate_symbol(symbol, 'invalid_prices', received_ms, source_ms)
        if source_ms is None:
            return self._invalidate_symbol(symbol, 'timestamp_missing', received_ms, source_ms)
        if not 0 <= received_ms-source_ms <= QUOTE_TTL_MS:
            return self._invalidate_symbol(symbol, 'timestamp_future' if source_ms > received_ms
                                           else 'quote_stale', received_ms, source_ms)
        item = self.series.get(symbol)
        if item and received_ms < item['received_ms']:
            return self._invalidate_symbol(symbol, 'receipt_out_of_order', received_ms, source_ms)
        if item is None:
            item = dict(bars=deque(maxlen=8), quote=None, received_ms=received_ms,
                        started_ms=received_ms,
                        bar=self._new_bar(received_ms//BAR_MS*BAR_MS, None))
            self.series[symbol] = item
        previous = item['quote']
        if source_ms < item.get('last_source_ms', source_ms):
            return self._invalidate_symbol(symbol, 'source_out_of_order', received_ms, source_ms)
        self._advance(item, received_ms, sequence_covered=_depth_id is not None and previous is not None)
        receipt_gap = received_ms-previous['received_at_ms'] if previous else None
        source_gap = source_ms-previous['data_asof_ms'] if previous else None
        gap = _depth_id is None and previous and (receipt_gap > QUOTE_TTL_MS or source_gap > QUOTE_TTL_MS)
        if gap:
            item['bar']['price_quality'] = 'unknown'
            item['bar']['price_quality_reason'] = 'quote_interval_unverified'
        if (not packet_observed or not previous or not previous.get('packet_observed') or gap
                or item.get('packet_continuity_start_ms') is None):
            item['packet_continuity_start_ms'] = received_ms if packet_observed else None
        quote = dict(kind='depth_sample' if _depth_id is not None else 'quote',
                     run_epoch=self.run_epoch, ingest_seq=self._next(),
                     available_at_ms=received_ms, data_asof_ms=source_ms,
                     bid=txt(bid), ask=txt(ask), quality='valid',
                     source_id=DEPTH_SOURCE if _depth_id is not None else 'binance_usdm_bookTicker',
                     depth_update_id=_depth_id, clock_basis='local_received_ms',
                     depth_generation=_depth_generation,
                     source_ts_ms=source_ms, received_at_ms=received_ms,
                     packet_observed=packet_observed, delivery_delay_ms=received_ms-source_ms,
                     receipt_gap_ms=receipt_gap, source_gap_ms=source_gap)
        item['quote'], item['received_ms'] = quote, received_ms
        item['last_source_ms'] = source_ms
        mid = (bid+ask)/2
        bar = item['bar']
        # Only the first quote at the boundary replaces the carried opening.
        # Further updates in that same millisecond must accumulate real lows.
        if received_ms == bar['start_ms'] and bar['quote_count'] == 0 and not bar.get('input_fault'):
            # A known interval gap cannot be erased by a tick exactly at a boundary.
            if not gap:
                bar.update(mid_open=txt(mid), mid_low=txt(mid), price_quality='valid',
                           price_quality_reason='', packet_capture=packet_observed,
                           depth_generation=_depth_generation)
        else:
            low = number(bar['mid_low'])
            bar['mid_low'] = txt(min(mid, low)) if low is not None else txt(mid)
        bar['quote_count'] += 1
        bar['packet_capture'] = bar.get('packet_capture', False) and packet_observed
        self._certify_closed_bars(item, quote)
        return True

    def _inputs(self, item, symbol):
        raw = [dict(bar) for bar in item['bars']] if item else []
        if item and item['quote']:
            raw.append(dict(item['quote']))
        if self.depth_history and symbol in self.bbo_quotes:
            raw.append(dict(self.bbo_quotes[symbol]))
        return raw

    def price_snapshot(self, symbol, known_trade_low, decision_ms, *, allocate_sequence=True):
        # Advance a private copy. Audit/health cannot alter the collector's bars,
        # decision counters or last decision. Audit-derived rows reserve real IDs;
        # health-only inspection uses a discarded local counter.
        local_seq = self.seq

        def next_local():
            nonlocal local_seq
            local_seq += 1
            return local_seq

        next_seq = self._next if allocate_sequence else next_local
        item = copy.deepcopy(self.series.get(symbol))
        if item:
            self._advance(item, decision_ms, next_seq)
        cutoff = next_seq()
        raw = self._inputs(item, symbol)
        evidence = build_evidence(raw, cutoff, dict(self.config, run_epoch=self.run_epoch,
            decision_ms=decision_ms, known_trade_low=str(known_trade_low) if known_trade_low is not None else None))
        if item and item['bar'].get('input_fault'):
            evidence['price_quality'] = 'unknown'
            evidence['price_quality_reasons'] = sorted(set(evidence['price_quality_reasons'])
                | {item['bar'].get('input_fault_reason') or 'input_fault'})
        return dict(evidence=evidence, inputs=raw, filter_config=dict(self.config),
                    input_diagnostics=self.input_diagnostics(symbol, decision_ms),
                    run_epoch=self.run_epoch, decision_ms=decision_ms, input_cutoff_seq=cutoff)

    def evaluate(self, symbol, candidate_id, known_trade_low, decision_ms):
        item = self.series.get(symbol)
        if item:
            self._advance(item, decision_ms)
        cutoff = self._next()
        legacy = dict(strategy_id='r45', setup_type='double_bottom', ready_to_emit=True,
                      decision_id=f'{self.run_epoch}:{candidate_id}:{cutoff}',
                      candidate_id=candidate_id, run_epoch=self.run_epoch,
                      decision_ms=decision_ms, input_cutoff_seq=cutoff)
        raw = self._inputs(item, symbol)
        evidence = build_evidence(raw, cutoff, dict(self.config, run_epoch=self.run_epoch,
                                  decision_ms=decision_ms, known_trade_low=str(known_trade_low)))
        if item and item['bar'].get('input_fault'):
            evidence['price_quality'] = 'unknown'
            evidence['price_quality_reasons'] = sorted(set(evidence['price_quality_reasons'])
                | {item['bar'].get('input_fault_reason') or 'input_fault'})
        quality = filter_confirmation(legacy, evidence, self.config)
        status = quality[0]['status']
        self.counts[status] += 1
        self.last_decision = dict(symbol=symbol, decision_ms=decision_ms,
                                  decision_id=legacy['decision_id'], status=status,
                                  reason=quality[0]['reason'])
        return dict(legacy=legacy, evidence=evidence, quality=quality,
                    inputs=raw, filter_config=dict(self.config),
                    input_diagnostics=self.input_diagnostics(symbol, decision_ms))


async def confirmation_quote_loop(state, cfg, client_factory):
    """Run confirmation quotes or isolated, on-demand fourth-entry quotes."""
    from core.radar_fourth_live import fourth_mode

    if not fourth_mode(cfg):
        if getattr(cfg, 'live_confirmation_policy', 'LEGACY') != 'LEGACY':
            await _confirmation_quote_worker(state, client_factory, state.entry_opt_filter)
        return

    from core.http_transport import abandon_cancelled_tasks

    shard_count = 4
    filters = {i: LiveEntryFilter(cfg, depth_history=False) for i in range(shard_count)}
    state.fourth_quote_streams = {i: live.quote_streams for i, live in filters.items()}
    tasks = [asyncio.create_task(
        _confirmation_quote_worker(state, client_factory, live, shard=(i, shard_count)),
        name=f'fourth_quotes_{i}',
    ) for i, live in filters.items()]
    try:
        await asyncio.gather(*tasks)
    finally:
        await abandon_cancelled_tasks(tasks)


async def _confirmation_quote_worker(state, client_factory, live, *, shard=None):
    from core.http_transport import abandon_cancelled_tasks, wait_or_abandon
    from core.radar_fourth_live import record_fourth_bbo
    from core.trade_feed import shard_index

    fourth = shard is not None
    label = str(shard[0]) if fourth else 'legacy'

    def wanted_symbols():
        if not fourth:
            return set(state.watchlist)
        shadow = state.radar_fourth_shadow
        if shadow is None:
            return set()
        return {symbol for symbol in shadow.quote_symbols() if shard_index(symbol, shard[1]) == shard[0]}

    def still_wanted(symbol):
        if not fourth:
            return symbol in state.watchlist
        shadow = state.radar_fourth_shadow
        return shadow is not None and shadow.wants_quote(symbol)

    def ingest_quote(symbol, quote, received, *, packet_observed=False):
        if fourth:
            record_fourth_bbo(state, symbol, quote, received)
            if symbol in state.fourth_entry_bbo:
                live.last_error = ''
        elif live.ingest_quote(symbol, quote.get('bid'), quote.get('ask'),
                               quote.get('timestamp'), received, packet_observed=packet_observed):
            live.last_error = ''

    def invalidate_generation(reason):
        nonlocal invalidated
        if not invalidated:
            invalidated = True
            if depth is not None:
                depth.retired = True
            live.reset_quotes(reason)
            if fourth:
                for symbol in workers:
                    state.fourth_entry_bbo.pop(symbol, None)

    async def watch_depth(symbol):
        owner = asyncio.current_task()
        try:
            while depth_workers.get(symbol) is owner:
                await subscriptions.watch_depth(symbol)
        except asyncio.CancelledError:
            raise
        except Exception:
            if depth_workers.get(symbol) is owner:
                invalidate_generation('depth_stream_error')
            raise

    async def watch_symbol(client, symbol):
        owner = asyncio.current_task()
        try:
            while workers.get(symbol) is owner:
                result = await client.watch_bids_asks([symbol])
                # A late completion after removal cannot resurrect its cache.
                if invalidated or workers.get(symbol) is not owner:
                    return
                if not still_wanted(symbol):
                    continue
                live.quote_streams['consumer_notifications'] += 1
                # A watch result is a notification, not a complete packet log.
                # Native packet ingress has already consumed every update.
                if subscriptions.packet_ingress:
                    continue
                quote = result.get(symbol)
                if quote is not None:
                    ingest_quote(symbol, quote, int(time.time()*1000))
        except asyncio.CancelledError:
            raise
        except Exception:
            if workers.get(symbol) is not owner:
                return
            # Invalidate synchronously, before a manager tick or a reconnect.
            invalidate_generation('stream_error')
            raise

    while True:
        if not wanted_symbols():
            await asyncio.sleep(1)
            continue
        client = None
        workers = {}
        depth_workers = {}
        depth = None
        snapshot_task = None
        invalidated = False
        subscriptions = None
        retry = False
        phase = 'connect'
        try:
            client = client_factory()
            if live.depth_history:
                depth = DepthSupervisor(live, client)
            def receive_quote(quote, received_ms):
                symbol = quote.get('symbol')
                if invalidated or symbol not in workers:
                    return
                if not still_wanted(symbol):
                    # Even removal/readdition between manager ticks must not
                    # stitch across packets deliberately excluded from capture.
                    live.remove_symbol(symbol)
                    if fourth:
                        state.fourth_entry_bbo.pop(symbol, None)
                    if depth is not None:
                        depth.remove(symbol)
                    return
                if depth is not None and symbol not in depth.books:
                    depth.add(symbol)
                live.quote_streams['ingress_packets'] += 1
                try:
                    ingest_quote(symbol, quote, received_ms, packet_observed=True)
                except Exception as exc:
                    # Fail closed synchronously, before any consumer can emit.
                    live.last_error = type(exc).__name__
                    live.quote_streams['ingress_errors'] += 1
                    invalidate_generation('ingress_error')
                    # Let CCXT finish handling the frame. The manager retires
                    # this generation, rather than stranding its receive loop.

            def receive_depth(symbol, event, received_ms):
                if invalidated or symbol not in workers:
                    return
                if symbol not in state.watchlist:
                    depth.remove(symbol)
                    live.remove_symbol(symbol)
                    return
                if symbol not in depth.books:
                    depth.add(symbol)
                try:
                    depth.ingest(symbol, event, received_ms)
                except Exception as exc:
                    live.last_error = type(exc).__name__
                    live.quote_streams['ingress_errors'] += 1
                    invalidate_generation('depth_ingress_error')

            subscriptions = BinanceQuoteSubscriptions(client, on_quote=receive_quote,
                                                       on_depth=receive_depth if depth is not None else None)
            live.quote_streams['ingress_mode'] = ('packet' if subscriptions.packet_ingress
                                                 else 'consumer_compat')
            live.quote_streams['connections'] += 1
            live.connected_at_ms = int(time.time()*1000)
            live.quote_streams['running'] = True
            live.reset_quotes('connect')
            if depth is not None:
                snapshot_task = asyncio.create_task(depth.run_snapshots())
            while True:
                phase = 'membership'
                wanted = wanted_symbols()
                if depth is not None and len(wanted) > 256:
                    raise RuntimeError('confirmation public stream capacity exceeded')
                removed = set(workers) - wanted
                added = wanted - set(workers)
                if removed or added:
                    live.quote_streams['membership_changes'] += 1
                retiring = []
                for symbol in removed:
                    live.remove_symbol(symbol)
                    if fourth:
                        state.fourth_entry_bbo.pop(symbol, None)
                    retiring.append(workers.pop(symbol))
                    if depth is not None:
                        depth.remove(symbol)
                        retiring.append(depth_workers.pop(symbol))
                if retiring:
                    await abandon_cancelled_tasks(retiring, timeout_s=.2)
                    # Unchanged workers continue ingesting while ACK is pending.
                    await subscriptions.unsubscribe(removed)
                for symbol in sorted(added):
                    workers[symbol] = asyncio.create_task(watch_symbol(client, symbol))
                    if depth is not None:
                        depth.add(symbol)
                        depth_workers[symbol] = asyncio.create_task(watch_depth(symbol))
                live.quote_streams['active_symbols'] = len(workers)
                if not workers:
                    break
                phase = 'receive'
                owned = set(workers.values()) | set(depth_workers.values())
                if snapshot_task is not None:
                    owned.add(snapshot_task)
                done, _ = await asyncio.wait(owned, timeout=1,
                                             return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()  # Includes cancellation; never hide a dead consumer.
                    raise RuntimeError('bookTicker consumer ended unexpectedly')
                if invalidated:
                    raise RuntimeError('quote ingress invalidated')
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            live.last_error = type(exc).__name__
            live.quote_streams['faults'] += 1
            live.quote_streams['last_fault'] = f'{phase}:{live.last_error}'
            log.warning('确认报价连接失效 shard=%s generation=%s phase=%s error=%s',
                        label, live.quote_streams['connections'], phase, live.last_error)
            invalidate_generation('client_error')
            retry = True
        finally:
            # Invalidate first, even if client shutdown is slow or fails.
            live.quote_streams['running'] = False
            live.quote_streams['active_symbols'] = 0
            invalidate_generation('client_closed')
            retiring = list(workers.values()) + list(depth_workers.values())
            if snapshot_task is not None:
                retiring.append(snapshot_task)
            workers.clear()  # Revoke ownership even if a third-party await ignores cancellation.
            depth_workers.clear()
            if subscriptions is not None:
                subscriptions.retire()
            await abandon_cancelled_tasks(retiring, timeout_s=0.2)
            if client is not None:
                try:
                    if subscriptions is not None:
                        await subscriptions.close()
                    else:
                        await wait_or_abandon(client.close(), 3)
                except Exception as exc:
                    live.quote_streams['close_errors'] += 1
                    log.warning('确认报价连接清理失败 shard=%s error=%s', label, type(exc).__name__)
        if retry:
            await asyncio.sleep(5)
