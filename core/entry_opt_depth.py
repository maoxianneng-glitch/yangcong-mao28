"""Bounded USD-M depth reconstruction. Public data only; never places orders.

Protocol: Binance USD-M snapshot U <= lastUpdateId <= u, then pu == previous u.
Snapshots restore current state, never missing historical price paths.
"""
import asyncio
from collections import deque
import time
import uuid

from core.entry_opt_contract import number

DEPTH_SOURCE = 'binance_usdm_diff_depth_mid_v1'
MAX_BUFFER = 128
MAX_LEVELS = 512
MAX_BUFFER_LEVELS = 4096
MAX_TOTAL_BUFFER_LEVELS = 32768
SNAPSHOT_LIMIT = 100


class DepthFault(ValueError):
    pass


def integer(value):
    if type(value) is not int or value < 0:
        raise DepthFault('invalid_sequence_or_time')
    return value


def levels(rows):
    if not isinstance(rows, list) or len(rows) > 4096:
        raise DepthFault('invalid_depth_levels')
    result = []
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) != 2:
            raise DepthFault('invalid_depth_level')
        if any(len(str(v)) > 64 for v in row):
            raise DepthFault('invalid_depth_price')
        price, size = map(number, row)
        if (price is None or size is None
                or price <= 0 or size < 0 or abs(price.adjusted()) > 100 or abs(size.adjusted()) > 100):
            raise DepthFault('invalid_depth_price')
        result.append((price, size))
    return result


class DepthBook:
    def __init__(self):
        self.buffer = deque(maxlen=MAX_BUFFER)
        self.buffer_levels = 0
        self.revision = 0
        self.epoch = uuid.uuid4().hex
        self.state, self.reason = 'SYNCING', 'initial_snapshot'
        self.bids, self.asks = {}, {}
        self.nonce = self.source_ms = self.received_ms = None
        self.bid_frontier = self.ask_frontier = None
        self.linked = False
        self.snapshot_installed_ms = None
        self.failures, self.retry_at = 0, 0.0

    def invalidate(self, reason):
        self.revision += 1
        self.state, self.reason = 'GAP', reason
        self.bids.clear()
        self.asks.clear()
        self.buffer.clear()
        self.buffer_levels = 0
        self.nonce = self.source_ms = self.received_ms = None
        self.linked = False
        self.snapshot_installed_ms = None

    def _apply(self, event, received_ms):
        first, last, previous, source = (integer(event[k]) for k in ('U', 'u', 'pu', 'E'))
        if first > last or previous > last or source > received_ms:
            raise DepthFault('invalid_depth_sequence')
        if last < self.nonce or (self.linked and last == self.nonce):
            return False  # duplicate/covered events are not new freshness
        if not self.linked:
            if not first <= self.nonce <= last:
                raise DepthFault('snapshot_does_not_bridge')
        elif previous != self.nonce:
            raise DepthFault('depth_sequence_gap')
        if self.source_ms is not None and source < self.source_ms:
            raise DepthFault('depth_source_out_of_order')
        for rows, book, frontier, bid in ((event['b'], self.bids, self.bid_frontier, True),
                                           (event['a'], self.asks, self.ask_frontier, False)):
            for price, size in levels(rows):
                # Only the price range seeded by the snapshot is known. Never
                # promote an unseeded, far-away level to the best quote.
                if (bid and price <= frontier) or (not bid and price >= frontier):
                    continue
                if size == 0:
                    book.pop(price, None)
                else:
                    book[price] = size
                    if len(book) > MAX_LEVELS:
                        raise DepthFault('depth_level_capacity')
        if not self.bids or not self.asks or max(self.bids) >= min(self.asks):
            raise DepthFault('depth_frontier_or_crossed_book')
        self.nonce, self.source_ms, self.received_ms = last, source, received_ms
        self.linked, self.state, self.reason = True, 'LIVE', ''
        return True

    def ingest(self, event, received_ms):
        if self.nonce is None:
            count = len(event['b'])+len(event['a'])
            if count > MAX_BUFFER_LEVELS:
                raise DepthFault('depth_buffer_capacity')
            if len(self.buffer) == MAX_BUFFER or self.buffer_levels+count > MAX_BUFFER_LEVELS:
                self.invalidate('depth_buffer_capacity')
            retained = {k:event[k] for k in ('U','u','pu','E')}
            retained.update(b=[tuple(row) for row in event['b']], a=[tuple(row) for row in event['a']])
            self.buffer.append((retained, received_ms))
            self.buffer_levels += count
            return False
        return self._apply(event, received_ms)

    def install(self, snapshot, available_ms):
        raw_nonce = snapshot['lastUpdateId']
        # CCXT's REST decoder (without orjson) deliberately quotes JSON numbers.
        # WS sequence fields are native ints; normalize this REST boundary only.
        if isinstance(raw_nonce, str) and raw_nonce.isascii() and raw_nonce.isdecimal() and len(raw_nonce) <= 24:
            raw_nonce = int(raw_nonce)
        nonce = integer(raw_nonce)
        bids, asks = levels(snapshot['bids']), levels(snapshot['asks'])
        if not bids or not asks or any(q <= 0 for _, q in bids+asks):
            raise DepthFault('invalid_depth_snapshot')
        self.bids, self.asks = dict(bids), dict(asks)
        if len(self.bids) > MAX_LEVELS or len(self.asks) > MAX_LEVELS:
            raise DepthFault('depth_level_capacity')
        self.bid_frontier, self.ask_frontier = min(self.bids), max(self.asks)
        self.bids.pop(self.bid_frontier)
        self.asks.pop(self.ask_frontier)
        if not self.bids or not self.asks or max(self.bids) >= min(self.asks):
            raise DepthFault('snapshot_range_too_shallow')
        self.nonce, self.linked = nonce, False
        self.state = 'SYNCING'
        self.snapshot_installed_ms = available_ms
        buffered = list(self.buffer)
        self.buffer.clear()
        self.buffer_levels = 0
        for event, received in buffered:
            self._apply(event, received)
        # A REST response may be ahead of the buffered stream. Keep its seed
        # and wait for a bridging event instead of repeatedly fetching snapshots.
        # All replayed events become usable only NOW. No backdated bars or lows.
        self.received_ms = available_ms
        self.failures, self.retry_at = 0, 0.0

    def best(self):
        return max(self.bids), min(self.asks)


class SnapshotBudget:
    """One request globally, <=300 weight/min at limit=100 (weight 5).

    Owned by the live collector, survives socket replacement. An abandoned HTTP
    request retains the slot until it actually terminates. 418 disables further
    snapshots; 429 and high shared-IP used weight pause admission.
    """
    def __init__(self):
        self.next_at = 0.0
        self.disabled = False
        self.reason = ''
        self.inflight = None
        self.requests = self.errors = 0

    async def fetch(self, client, market_id):
        now = time.monotonic()
        if self.disabled or now < self.next_at or (self.inflight and not self.inflight.done()):
            return None
        self.next_at = now+1.0
        self.requests += 1
        task = asyncio.create_task(client.fapiPublicGetDepth(dict(symbol=market_id, limit=SNAPSHOT_LIMIT)))
        self.inflight = task
        def consume(done):
            if not done.cancelled():
                done.exception()
        task.add_done_callback(consume)
        try:
            done, _ = await asyncio.wait({task}, timeout=10)
            if not done:
                task.cancel()
                raise DepthFault('snapshot_timeout')
            return task.result()
        except asyncio.CancelledError:
            task.cancel()
            raise
        except Exception as exc:
            self.errors += 1
            message = str(exc).lower()
            if '418' in message or 'ip banned' in message or 'banned until' in message:
                self.disabled, self.reason = True, 'ip_banned'
            elif '429' in message or 'ratelimit' in type(exc).__name__.lower():
                self.next_at = max(self.next_at, time.monotonic()+60)
                self.reason = 'rate_limited'
            raise
        finally:
            headers = getattr(client, 'last_response_headers', None) or {}
            for key, value in headers.items():
                if key.lower() == 'retry-after':
                    try:
                        delay = float(value)
                        if 0 <= delay <= 86400:
                            self.next_at = max(self.next_at, time.monotonic()+delay)
                    except (ValueError, TypeError):
                        pass
            try:
                used = max(int(v) for k, v in headers.items() if k.lower() == 'x-mbx-used-weight-1m')
                if used >= 1200:
                    self.next_at = max(self.next_at, time.monotonic()+60)
                    self.reason = 'shared_ip_weight_high'
            except (ValueError, TypeError):
                pass


class DepthSupervisor:
    def __init__(self, live, client):
        self.live, self.client = live, client
        self.books = {}
        self.retired = False
        self.packets = self.gaps = self.snapshots = 0
        if live.snapshot_budget is None:
            live.snapshot_budget = SnapshotBudget()
        live.depth_supervisor = self

    def add(self, symbol):
        self.books[symbol] = DepthBook()

    def remove(self, symbol):
        self.books.pop(symbol, None)

    def _fault(self, symbol, book, reason):
        self.gaps += 1
        book.invalidate(reason)
        self.live.invalidate_depth(symbol, reason)

    def _publish(self, symbol, book, received_ms):
        # A delayed event still updates sequence state, but invalidates the price
        # path. A later good event cannot make an unobserved stale interval valid.
        if not book.linked:
            return
        if not 0 <= received_ms-book.source_ms <= 1500:
            self.live.invalidate_depth(symbol, 'depth_event_stale')
            return
        bid, ask = book.best()
        self.live.ingest_depth_sample(symbol, bid, ask, book.source_ms, received_ms, book.nonce,
                                     generation=f'{book.epoch}:{book.revision}')

    def ingest(self, symbol, event, received_ms):
        book = self.books.get(symbol)
        if self.retired or book is None:
            return
        self.packets += 1
        try:
            # Validate before buffering as well; a frame cannot grow a buffer
            # without bounds by hiding an arbitrarily large level array.
            for k in ('U', 'u', 'pu', 'E'):
                integer(event[k])
            levels(event['b'])
            levels(event['a'])
            if (book.nonce is None and sum(b.buffer_levels for b in self.books.values())
                    +len(event['b'])+len(event['a']) > MAX_TOTAL_BUFFER_LEVELS):
                self._fault(symbol, book, 'global_depth_buffer_capacity')
                return
            revision = book.revision
            if book.ingest(event, received_ms):
                self._publish(symbol, book, received_ms)
            elif book.revision != revision:
                self.gaps += 1
                self.live.invalidate_depth(symbol, book.reason)
        except (DepthFault, KeyError, TypeError) as exc:
            self._fault(symbol, book, str(exc) if isinstance(exc, DepthFault) else 'malformed_depth_event')

    async def run_snapshots(self):
        while not self.retired:
            now = time.monotonic()
            for symbol, book in list(self.books.items()):
                if book.state == 'LIVE' or not book.buffer or now < book.retry_at:
                    continue
                if book.nonce is not None:
                    continue  # snapshot seed is waiting for a stream bridge
                try:
                    response = await self.live.snapshot_budget.fetch(self.client, self.client.market(symbol)['id'])
                    if response is None:
                        break
                    if self.retired or self.books.get(symbol) is not book:
                        continue
                    # Buffer overflow may discard an old prefix while HTTP is
                    # pending. The response must bridge the *current* buffer;
                    # dropping it solely for that revision would starve busy coins.
                    book.install(response, int(time.time()*1000))
                    self.snapshots += 1
                    self._publish(symbol, book, int(time.time()*1000))
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if self.books.get(symbol) is book and not self.retired:
                        self._fault(symbol, book, str(exc) if isinstance(exc, DepthFault) else type(exc).__name__)
                        book.failures += 1
                        book.retry_at = time.monotonic()+min(60, 2**min(book.failures, 6))
                break
            await asyncio.sleep(.1)

    def health(self):
        counts = {s: 0 for s in ('LIVE', 'SYNCING', 'GAP', 'STALE')}
        now = int(time.time()*1000)
        for book in self.books.values():
            state = book.state
            if state == 'LIVE' and (book.source_ms is None or not 0 <= now-book.source_ms <= 1500):
                state = 'STALE'
            counts[state] += 1
        budget = self.live.snapshot_budget
        reasons = {}
        for book in self.books.values():
            if book.reason:
                reasons[book.reason] = reasons.get(book.reason, 0)+1
        return dict(history_source=DEPTH_SOURCE, states=counts, packets=self.packets, gaps=self.gaps,
                    snapshots=self.snapshots, buffered=sum(len(b.buffer) for b in self.books.values()),
                    buffered_levels=sum(b.buffer_levels for b in self.books.values()),
                    levels=sum(len(b.bids)+len(b.asks) for b in self.books.values()),
                    snapshot_requests=budget.requests, snapshot_errors=budget.errors,
                    reasons=reasons, snapshot_inflight=bool(budget.inflight and not budget.inflight.done()),
                    snapshot_disabled=budget.disabled,
                    snapshot_pause_s=max(0, round(budget.next_at-time.monotonic(), 1)),
                    snapshot_pause_reason=budget.reason if budget.disabled or time.monotonic()<budget.next_at else '')
