"""Instance-local Binance USDM bookTicker subscription adapter.

Verified against the installed CCXT 4.5.52 helper. All consumers of this
dedicated public client share one socket; ordinary pool changes do not recycle
it. A failed/unsupported unsubscribe is fatal to this client, never assumed ACK.
"""
from core.http_transport import wait_or_abandon
from weakref import WeakSet
import time


class BinanceQuoteSubscriptions:
    def __init__(self, client, on_quote=None, on_depth=None):
        self.client = client
        self.retired = False
        self.observed = WeakSet()
        self._parse_ws_ticker = getattr(client, 'parse_ws_ticker', None)
        self.packet_ingress = on_quote is not None and callable(self._parse_ws_ticker)
        self.on_quote = on_quote
        self.on_depth = on_depth
        self.depth_symbols = {}
        self.depth_tokens = {}
        self.depth_ingress = on_depth is not None
        if self.depth_ingress:
            if not callable(getattr(client, 'handle_order_book', None)):
                raise RuntimeError('native USD-M depth ingress unavailable')
            # This dedicated client never constructs CCXT orderbooks and never
            # triggers its automatic, unbudgeted REST snapshot machinery.
            client.handle_order_book = self.handle_depth
        if self.packet_ingress:
            # CCXT may drain several frames before a watch Future can resume.
            # Capture every parsed packet, before its latest-value cache/resolve.
            # This is instance-local to the dedicated public quote client.
            client.parse_ws_ticker = self.parse_ws_ticker
        self._watch_multiple = getattr(client, 'watch_multiple', None)
        if callable(self._watch_multiple):
            client.watch_multiple = self.watch_multiple
        options = getattr(client, 'options', None)
        if not isinstance(options, dict):
            options = {}
            client.options = options
        # Subscribe and unsubscribe combinations must resolve to the same socket.
        options.setdefault('streamLimits', {})['future'] = 1

    def handle_depth(self, socket, message):
        symbol = self.depth_symbols.get(message.get('s'))
        if self.retired or symbol is None:
            return
        self.on_depth(symbol, message, int(time.time()*1000))
        socket.resolve(True, 'yc_depth:' + symbol)

    async def watch_depth(self, symbol):
        token = self.depth_tokens.setdefault(symbol, object())
        await self.client.load_markets()
        if self.retired or self.depth_tokens.get(symbol) is not token:
            raise RuntimeError('depth subscription retired')
        market = self.client.market(symbol)
        self.depth_symbols[market['id']] = symbol
        url = self.client.get_ws_url('future', 'public') + '/' + self.client.stream('future', 'ycDepth::'+symbol)
        request = dict(method='SUBSCRIBE', params=[market['lowercaseId']+'@depth@100ms'],
                       id=self.client.request_id(url))
        key = 'yc_depth:'+symbol
        return await self.client.watch_multiple(url, [key], request, [key], {'id': request['id']})

    async def unsubscribe_depth(self, symbols):
        if not self.depth_ingress or not symbols:
            return
        for symbol in symbols:
            self.depth_tokens.pop(symbol, None)
        markets = [self.client.market(s) for s in symbols]
        url = self.client.get_ws_url('future', 'public') + '/' + self.client.stream('future', 'ycDepth::'+symbols[0])
        request_id = self.client.request_id(url)
        key = 'yc_depth_unsubscribe:'+str(request_id)
        def ack(socket, message, subscription=None):
            if 'result' not in message or message['result'] is not None:
                socket.reject(RuntimeError('depth unsubscribe rejected'), key)
                return
            for symbol in symbols:
                socket.subscriptions.pop('yc_depth:'+symbol, None)
            socket.subscriptions.pop(key, None)
            socket.resolve(True, key)
        request = dict(method='UNSUBSCRIBE', params=[m['lowercaseId']+'@depth@100ms' for m in markets], id=request_id)
        result = await wait_or_abandon(self.client.watch_multiple(
            url, [key], request, [key], {'id': str(request_id), 'method': ack}), 3)
        if result is not True:
            raise RuntimeError('depth unsubscribe was not acknowledged')
        for market in markets:
            self.depth_symbols.pop(market['id'], None)
            self._refund('ycDepth::'+market['symbol'])

    def _refund(self, key):
        mapping = self.client.options.get('streamBySubscriptionsHash', {})
        counts = self.client.options.get('numSubscriptionsByStream', {})
        stream = mapping.pop(key, None)
        if stream is not None:
            counts[str(stream)] = max(0, int(counts.get(str(stream), 0))-1)

    def parse_ws_ticker(self, message, market_type):
        received_ms = int(time.time()*1000)
        parsed = self._parse_ws_ticker(message, market_type)
        if (not self.retired and isinstance(message, dict)
                and message.get('e', 'bookTicker') == 'bookTicker'
                and 'b' in message and 'a' in message):
            self.on_quote(parsed, received_ms)
        return parsed

    def _observe(self, future):
        if future not in self.observed:
            self.observed.add(future)
            future.add_done_callback(self._consume_retired_future)

    def watch_multiple(self, url, hashes, *args, **kwargs):
        if self.retired:
            raise RuntimeError('quote client is retired')
        result = self._watch_multiple(url, hashes, *args, **kwargs)
        socket = self.client.clients.get(url)
        if socket is not None:
            for key in hashes:
                future = socket.futures.get(key)
                if future is not None:
                    self._observe(future)
        return result

    def retire(self):
        self.retired = True
        for socket in list((getattr(self.client, 'clients', None) or {}).values()):
            for future in list(socket.futures.values()):
                self._observe(future)

    async def close(self, timeout_s=3):
        """Dedicated public client only: session cleanup survives a stalled WS close."""
        self.retire()
        try:
            await wait_or_abandon(self.client.close(), timeout_s)
        finally:
            # CCXT closes sockets before its HTTP session. Cancellation in the
            # first phase must not skip cleanup of the session this client owns.
            session = getattr(self.client, 'session', None)
            if session is not None and getattr(self.client, 'own_session', False):
                try:
                    await wait_or_abandon(session.close(), timeout_s)
                    if getattr(self.client, 'session', None) is session:
                        self.client.session = None
                finally:
                    for name in ('close_connector', 'close_proxy_sessions'):
                        close = getattr(self.client, name, None)
                        if callable(close):
                            await wait_or_abandon(close(), timeout_s)

    @staticmethod
    def _consume_retired_future(future):
        # Retiring a leaf rejects it with UnsubscribeError. Read that exception
        # even when its only consumer has already been cancelled.
        if not future.cancelled():
            future.exception()

    async def unsubscribe(self, symbols):
        symbols = sorted(set(symbols))
        if not symbols:
            return
        for symbol in symbols:
            self.depth_tokens.pop(symbol, None)
        helper = getattr(self.client, 'watch_multi_ticker_helper', None)
        if not callable(helper):
            raise RuntimeError('bookTicker incremental unsubscribe is unsupported')
        for socket in (getattr(self.client, 'clients', None) or {}).values():
            for symbol in symbols:
                future = socket.futures.get('bidask:bookTicker@' + symbol)
                if future is not None:
                    future.add_done_callback(self._consume_retired_future)
        acknowledged = await wait_or_abandon(
            helper('watchBidsAsks', 'bookTicker', symbols, {}, True), 3)
        if acknowledged is not True:
            raise RuntimeError('bookTicker unsubscribe was not acknowledged')
        # CCXT charges one unit per stream hash and does not refund it on ACK.
        # Only this client's per-symbol hashes and the temporary unsubscribe
        # combination belong to us. Do not refund before the actual ACK.
        options = self.client.options
        mapping = options.get('streamBySubscriptionsHash', {})
        counts = options.get('numSubscriptionsByStream', {})
        keys = {'bookTicker::' + symbol for symbol in symbols}
        keys.add('bookTicker::' + ','.join(symbols))
        for key in keys:
            stream = mapping.pop(key, None)
            if stream is not None:
                counts[str(stream)] = max(0, int(counts.get(str(stream), 0)) - 1)
        await self.unsubscribe_depth(symbols)
        cache = getattr(self.client, 'bidsasks', None)
        if isinstance(cache, dict):
            for symbol in symbols:
                cache.pop(symbol, None)
