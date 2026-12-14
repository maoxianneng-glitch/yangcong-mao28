"""Offline packet/clock regressions; no account client, files or network."""
import copy
import asyncio
from decimal import Decimal
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import ccxt.pro as ccxtpro

from core.entry_opt_diagnostics import confirmation_input_health
from core.entry_opt_evidence import build_evidence
from core.entry_opt_live import LiveEntryFilter
from core.entry_opt_live import confirmation_quote_loop
from core.entry_opt_quotes import BinanceQuoteSubscriptions


def live_filter():
    return LiveEntryFilter(SimpleNamespace(live_confirmation_policy='QUALITY_PRICE'), run_epoch='packets')


def feed(live, until=24900, *, packet=True, delay=0):
    for received in range(0, until+1, 100):
        mid = Decimal('100') if received % 10000 == 0 else Decimal('99' if received < 10000 else '99.8')
        if received >= 20000:
            mid = Decimal('100.4')
        live.ingest_quote('A', str(mid-Decimal('.01')), str(mid+Decimal('.01')),
                          received-delay, received, packet_observed=packet)


class PacketCoverageTests(unittest.TestCase):
    def test_valid_window_does_not_expire_before_next_boundary(self):
        live = live_filter()
        feed(live)
        row = live.evaluate('A', 'native', '100', 24999)
        evidence = row['evidence']
        self.assertEqual(evidence['data_asof_ms'], 19900)  # actual source time is retained
        self.assertEqual(evidence['feature_asof_ms'], 20000)
        self.assertEqual(evidence['feature_clock_basis'], 'verified_window_end')
        self.assertEqual(row['quality'][0]['status'], 'selected')
        self.assertEqual(live.config['quote_ttl_ms'], 1500)
        self.assertEqual(live.config['feature_ttl_ms'], 5000)

    def test_consumer_cache_without_packet_capture_cannot_certify_coverage(self):
        live = live_filter()
        feed(live, packet=False)
        row = live.evaluate('A', 'native', '100', 24999)
        self.assertEqual(row['evidence']['feature_clock_basis'], 'last_quote_observation')
        self.assertEqual(row['quality'][0]['status'], 'unknown')

    def test_new_quote_cannot_extend_old_window_or_allow_stale_buy_price(self):
        live = live_filter()
        feed(live, until=22000)
        row = live.evaluate('A', 'native', '100', 24900)
        self.assertEqual(row['evidence']['feature_asof_ms'], 20000)
        self.assertIsNone(row['evidence']['bid'])
        self.assertEqual(row['quality'][0]['status'], 'unknown')
        self.assertEqual(live.evaluate('A', 'later', '100', 60000)['quality'][0]['status'], 'unknown')

    def test_receipt_gap_and_delivery_delay_are_not_added_together(self):
        live = live_filter()
        for received, source in [(0, 0), (1000, 0), (2000, 1000)]:
            live.ingest_quote('A', 100, 101, source, received, packet_observed=True)
        self.assertEqual(live.series['A']['bar']['price_quality'], 'valid')
        quote = live.series['A']['quote']
        self.assertEqual((quote['receipt_gap_ms'], quote['source_gap_ms'], quote['delivery_delay_ms']),
                         (1000, 1000, 1000))

    def test_unverified_quiet_interval_is_still_unknown_even_at_boundary(self):
        live = live_filter()
        live.ingest_quote('A', 100, 101, 3000, 3000, packet_observed=True)
        live.ingest_quote('A', 100, 101, 5000, 5000, packet_observed=True)
        bar = live.series['A']['bar']
        self.assertEqual(bar['price_quality'], 'unknown')
        self.assertEqual(bar['price_quality_reason'], 'quote_interval_unverified')
        self.assertIsNone(bar.get('observation_end_ms'))

    def test_bad_packet_then_fresh_packets_cannot_heal_faulty_window(self):
        live = live_filter()
        feed(live, until=21900)
        self.assertFalse(live.ingest_quote('A', 103, 102, 22000, 22000, packet_observed=True))
        for t in range(22100, 25101, 100):
            live.ingest_quote('A', 100.39, 100.41, t, t, packet_observed=True)
        row = live.evaluate('A', 'native', '100', 25100)
        self.assertEqual(row['quality'][0]['status'], 'unknown')
        bad = next(b for b in row['inputs'] if b['kind'] == 'bar' and b['start_ms'] == 20000)
        self.assertEqual(bad['input_fault_reason'], 'invalid_prices')
        self.assertIsNone(bad.get('observation_end_ms'))

    def test_source_must_reach_boundary_before_it_can_be_certified(self):
        live = live_filter()
        feed(live, until=19900)
        live.ingest_quote('A', 100.39, 100.41, 19950, 20050, packet_observed=True)
        self.assertIsNone(live.series['A']['bars'][-1].get('observation_end_ms'))
        frozen = live.price_snapshot('A', 100, 20050)
        live.ingest_quote('A', 100.39, 100.41, 20050, 20100, packet_observed=True)
        self.assertEqual(live.series['A']['bars'][-1]['observation_end_ms'], 20000)
        self.assertEqual(frozen['evidence']['feature_clock_basis'], 'last_quote_observation')
        self.assertIsNone(frozen['inputs'][-2].get('observation_end_ms'))
        replay = build_evidence(frozen['inputs'], frozen['input_cutoff_seq'],
                                dict(live.config, run_epoch=live.run_epoch, decision_ms=20050))
        self.assertEqual(replay['feature_clock_basis'], 'last_quote_observation')

    def test_health_cannot_fabricate_or_mutate_coverage(self):
        live = live_filter()
        feed(live, until=19900)
        live.quote_streams.update(running=True, connections=1)
        before = copy.deepcopy(live.series)
        seq = live.seq
        for now in (20000, 22000, 24900):
            confirmation_input_health(live, ['A'], enabled=True, now_ms=now)
        self.assertEqual(live.series, before)
        self.assertEqual(live.seq, seq)

    def test_forged_future_or_out_of_cutoff_coverage_does_not_renew_feature(self):
        live = live_filter()
        feed(live)
        snapshot = live.price_snapshot('A', 100, 24900)
        for field, value in [('coverage_received_ms', 25000), ('coverage_ingest_seq', snapshot['input_cutoff_seq']+1),
                             ('coverage_source_ts_ms', 19999), ('coverage_start_ms', 19000),
                             ('packet_capture', False), ('coverage_contract', 'socket_is_alive')]:
            rows = copy.deepcopy(snapshot['inputs'])
            bar = next(b for b in rows if b['kind'] == 'bar' and b['end_ms'] == 20000)
            bar[field] = value
            e = build_evidence(rows, snapshot['input_cutoff_seq'],
                               dict(live.config, run_epoch=live.run_epoch, decision_ms=24900))
            self.assertEqual(e['feature_clock_basis'], 'last_quote_observation', field)

    def test_diagnostics_distinguish_quality_quote_and_feature_age(self):
        live = live_filter()
        feed(live, packet=False)
        live.quote_streams.update(running=True, connections=1)
        health = confirmation_input_health(live, ['A'], enabled=True, now_ms=24999)
        self.assertEqual(health['unavailable_reasons'], {'feature_expired': 1})
        health = confirmation_input_health(live, ['A'], enabled=True, now_ms=30000)
        self.assertEqual(health['unavailable_reasons']['current_quote_unavailable'], 1)
        self.assertIn('closing_quote_unavailable', health['unavailable_reasons'])


class NativePacketIngressTests(unittest.IsolatedAsyncioTestCase):
    async def test_loop_does_not_ingest_a_notification_twice_or_accept_removed_symbol(self):
        class Client:
            def __init__(self):
                self.options, self.clients = {}, {}
                self.queue = asyncio.Queue()
                self.started = asyncio.Event()

            def parse_ws_ticker(self, message, market_type):
                return dict(symbol='A', bid=message['b'], ask=message['a'], timestamp=message['E'])

            async def watch_bids_asks(self, symbols):
                self.started.set()
                return await self.queue.get()

            async def close(self):
                pass

        client = Client()
        live = live_filter()
        state = SimpleNamespace(watchlist=['A'], entry_opt_filter=live)
        task = asyncio.create_task(confirmation_quote_loop(
            state, SimpleNamespace(live_confirmation_policy='QUALITY_PRICE'), lambda: client))
        try:
            await asyncio.wait_for(client.started.wait(), 1)
            with patch('core.entry_opt_quotes.time.time', return_value=10):
                quote = client.parse_ws_ticker(dict(e='bookTicker', E=10000, b=100, a=101), 'contract')
            client.queue.put_nowait({'A': quote})
            for _ in range(100):
                if live.quote_streams['consumer_notifications']:
                    break
                await asyncio.sleep(.001)
            self.assertEqual(live.quote_streams['ingress_mode'], 'packet')
            self.assertEqual(live.quote_streams['ingress_packets'], 1)
            self.assertEqual(live.series['A']['bar']['quote_count'], 1)
            state.watchlist = []
            with patch('core.entry_opt_quotes.time.time', return_value=10.1):
                client.parse_ws_ticker(dict(e='bookTicker', E=10100, b=98, a=99), 'contract')
            self.assertNotIn('A', live.series)
            state.watchlist = ['A']
            with patch.object(live, 'ingest_quote', side_effect=RuntimeError('test ingress failure')), \
                 patch('core.entry_opt_quotes.time.time', return_value=10.2):
                client.parse_ws_ticker(dict(e='bookTicker', E=10200, b=100, a=101), 'contract')
            self.assertEqual(live.series, {})
            self.assertEqual(live.quote_streams['ingress_errors'], 1)
            # Manager must retire a broken generation even if no watch Future
            # completes after the callback error. Its timeout is one second.
            deadline = asyncio.get_running_loop().time()+2
            while not live.quote_streams['faults'] and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(.01)
            self.assertEqual(live.quote_streams['faults'], 1)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.assertFalse(live.quote_streams['running'])
        self.assertEqual(live.series, {})

    async def test_native_batch_captures_low_even_without_resuming_consumer(self):
        exchange = ccxtpro.binanceusdm({'newUpdates': True})
        symbol = 'AAA/USDT:USDT'
        exchange.set_markets([dict(id='AAAUSDT', symbol=symbol, base='AAA', quote='USDT', settle='USDT',
                                  type='swap', spot=False, swap=True, future=False, linear=True,
                                  inverse=False, active=True, contract=True, lowercaseId='aaausdt')])
        captured = []
        live = live_filter()

        def receive(parsed, received):
            captured.append(parsed['bid'])
            live.ingest_quote('A', parsed['bid'], parsed['ask'], parsed['timestamp'], received,
                              packet_observed=True)

        adapter = BinanceQuoteSubscriptions(exchange, on_quote=receive)
        # Match CCXT's native one-shot Future: only the first resolve wakes a
        # consumer; subsequent frames in this synchronous batch update its cache.
        notifications = []
        def resolve(result, key):
            if key == 'bidask:bookTicker@'+symbol and not notifications:
                notifications.append(result)
        socket = SimpleNamespace(url='wss://fstream.binance.com/ws/test', resolve=resolve)
        try:
            with patch('core.entry_opt_quotes.time.time', return_value=10):
                for bid, ask in [('100', '100.02'), ('98', '98.02'), ('100', '100.02')]:
                    exchange.handle_bids_asks(socket, dict(e='bookTicker', E=10000, T=10000,
                                                          s='AAAUSDT', b=bid, a=ask, B='1', A='1', u=1))
            self.assertEqual(captured, [100.0, 98.0, 100.0])
            self.assertEqual(len(notifications), 1)
            self.assertEqual(live.series['A']['bar']['quote_count'], 3)
            self.assertEqual(live.series['A']['bar']['mid_low'], '98.01')
            adapter.retire()
            with patch('core.entry_opt_quotes.time.time', return_value=10.1):
                exchange.handle_bids_asks(socket, dict(e='bookTicker', E=10100, s='AAAUSDT',
                                                      b='97', a='97.02', B='1', A='1', u=2))
            self.assertEqual(len(captured), 3)
        finally:
            await exchange.close()
