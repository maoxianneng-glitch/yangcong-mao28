import asyncio
import json
import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from core.entry_opt_live import LiveEntryFilter, confirmation_quote_loop
from core.oms import OrderManager
from entry_opt_helpers import feed_price_reaction


class QuoteEvidenceRepairs(unittest.TestCase):
    def test_bad_packet_preserves_history_but_invalidates_current_window(self):
        live = LiveEntryFilter(SimpleNamespace(live_confirmation_policy='QUALITY_PRICE'))
        feed_price_reaction(live)
        self.assertFalse(live.ingest_quote('A', 103, 102, 22001, 22001))
        row = live.evaluate('A', 'bad', '100', 22002)
        self.assertEqual(row['quality'][0]['status'], 'unknown')
        self.assertGreater(len(row['inputs']), 0)
        self.assertIsNone(row['evidence']['bid'])
        self.assertEqual(row['input_diagnostics']['last_fault']['reason'], 'invalid_prices')
        # A fresh packet cannot erase an already observed hole in this bar.
        live.ingest_quote('A', 100.3, 100.4, 22003, 22003)
        self.assertEqual(live.series['A']['bar']['price_quality'], 'unknown')
        self.assertEqual(live.evaluate('A', 'after-recovery', '100', 22004)['quality'][0]['status'], 'unknown')

    def test_fault_diagnostics_do_not_leak_future_information(self):
        live = LiveEntryFilter(SimpleNamespace(live_confirmation_policy='QUALITY_PRICE'))
        live.ingest_quote('A', 1, 2, 1, 2000)
        self.assertIsNone(live.price_snapshot('A', 1, 1000)['input_diagnostics']['last_fault'])


class ConnectionRepairs(unittest.IsolatedAsyncioTestCase):
    async def test_feed_cancellation_survives_a_simultaneous_dirty_event(self):
        from core.trade_feed import TradeFeedSupervisor
        from core.state import AppState
        feed = TradeFeedSupervisor(AppState(), SimpleNamespace(paper_trading_enabled=True),
            SimpleNamespace(trades={}, orderbooks={}), debounce_s=0)
        task = asyncio.create_task(feed.run())
        await asyncio.sleep(0)
        feed._dirty.set()
        task.cancel()
        done, _ = await asyncio.wait({task}, timeout=.2)
        if not done:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.assertTrue(done, 'notification must not swallow the cancellation')
        self.assertTrue(task.cancelled())

    async def test_cancelled_ccxt_race_does_not_leave_an_unread_leaf_error(self):
        from ccxt.async_support.base.ws.future import Future
        from core.entry_opt_quotes import BinanceQuoteSubscriptions
        leaf = Future()
        socket = SimpleNamespace(futures={'bidask:bookTicker@A': leaf})
        client = SimpleNamespace(options={}, clients={'wire': socket},
            watch_multiple=lambda *args: Future.race([leaf]))
        adapter = BinanceQuoteSubscriptions(client)
        race = adapter.watch_multiple('wire', ['bidask:bookTicker@A'])
        race.cancel()
        await asyncio.sleep(0)
        leaf.set_exception(ConnectionError('closed socket'))
        await asyncio.sleep(0)
        self.assertFalse(leaf._log_traceback)

    async def test_session_closes_even_when_socket_close_times_out(self):
        from core.entry_opt_quotes import BinanceQuoteSubscriptions
        class Session:
            closed = False
            async def close(self):
                self.closed = True
        class Client:
            def __init__(self):
                self.options, self.clients = {}, {}
                self.session, self.own_session = Session(), True
            async def close(self):
                await asyncio.sleep(10)
        client = Client()
        session = client.session
        with self.assertRaises(TimeoutError):
            await BinanceQuoteSubscriptions(client).close(timeout_s=.01)
        self.assertTrue(session.closed)
        self.assertIsNone(client.session)

    async def test_one_shared_fault_invalidates_only_once(self):
        class Client:
            def __init__(self):
                self.options, self.clients, self.queues = {}, {}, {}
            async def watch_bids_asks(self, symbols):
                queue = self.queues.setdefault(symbols[0], asyncio.Queue())
                raise await queue.get()
            async def close(self):
                pass
        client = Client()
        cfg = SimpleNamespace(live_confirmation_policy='QUALITY_PRICE')
        live = LiveEntryFilter(cfg)
        task = asyncio.create_task(confirmation_quote_loop(
            SimpleNamespace(watchlist=['A', 'B', 'C'], entry_opt_filter=live), cfg, lambda: client))
        try:
            for _ in range(100):
                if len(client.queues) == 3:
                    break
                await asyncio.sleep(.001)
            baseline = live.quote_streams['resets']
            for queue in client.queues.values():
                queue.put_nowait(ConnectionError('one physical fault'))
            for _ in range(100):
                if live.last_error:
                    break
                await asyncio.sleep(.001)
            self.assertEqual(live.quote_streams['resets'] - baseline, 1)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


class ManualOwnershipRepairs(unittest.TestCase):
    def test_manual_add_cannot_transfer_an_existing_strategy_position(self):
        with tempfile.TemporaryDirectory() as directory:
            oms = OrderManager(os.path.join(directory, 'oms.db'), state=SimpleNamespace(
                positions={'AAA/USDT:USDT': object()}))
            try:
                intent, _, _ = oms.create_intent(strategy='manual', role='manual_add',
                    symbol='AAA/USDT:USDT', side='buy', order_type='limit', amount=2,
                    price=1, params={}, idempotency_key='existing-owner')
                with patch.object(oms, '_remember_external_manual_hold') as remember:
                    oms.observe(dict(id='ex', clientOrderId=intent.client_order_id,
                        symbol=intent.symbol, side='buy', type='limit', filled=2, status='closed'))
                    remember.assert_not_called()
            finally:
                oms.close()

    def test_partial_cancel_remembers_filled_long_but_short_and_reduce_do_not(self):
        with tempfile.TemporaryDirectory() as directory:
            oms = OrderManager(os.path.join(directory, 'oms.db'))
            try:
                with patch.object(oms, '_remember_external_manual_hold') as remember:
                    for index, (side, reduce) in enumerate([('LONG', False), ('SHORT', False), ('LONG', True)]):
                        intent, _, _ = oms.create_intent(strategy='manual', role='manual_add',
                            symbol='AAA/USDT:USDT', side='buy', order_type='limit', amount=2,
                            price=1, params={'positionSide': side}, idempotency_key='cancel-'+str(index))
                        oms.observe(dict(id='ex'+str(index), clientOrderId=intent.client_order_id,
                            symbol=intent.symbol, side='buy', type='limit', amount=2, filled=1,
                            status='canceled', reduceOnly=reduce))
                    self.assertEqual(remember.call_count, 1)
                    self.assertEqual(remember.call_args.kwargs['status'], 'PARTIALLY_FILLED')
            finally:
                oms.close()

    def test_known_manual_partial_fill_is_remembered_but_replay_is_not(self):
        with tempfile.TemporaryDirectory() as directory:
            oms = OrderManager(os.path.join(directory, 'oms.db'))
            try:
                intent, _, _ = oms.create_intent(strategy='manual', role='manual_add',
                    symbol='AAA/USDT:USDT', side='buy', order_type='limit', amount=2,
                    price=1, params={'positionSide': 'LONG'}, idempotency_key='manual-test')
                order = dict(id='ex', clientOrderId=intent.client_order_id,
                    symbol=intent.symbol, side='buy', type='limit', amount=2,
                    price=1, filled=1, status='open')
                with patch.object(oms, '_remember_external_manual_hold') as remember:
                    oms.observe(order)
                    self.assertEqual(remember.call_count, 1)
                    oms.observe(dict(order))
                    self.assertEqual(remember.call_count, 1)
                    order.update(status='closed', filled=2)
                    oms.observe(order)
                    self.assertEqual(remember.call_count, 2)
                    # Metadata changes in an old FILLED replay cannot resurrect a flat coin.
                    order['average'] = 1.01
                    oms.observe(order)
                    self.assertEqual(remember.call_count, 2)
            finally:
                oms.close()


class ArchiveRepairs(unittest.IsolatedAsyncioTestCase):
    async def test_archive_write_failure_cannot_remove_source(self):
        from core.path_archive import archive_inactive_paths
        track = dict(candidate_id='a', symbol='AAA/USDT:USDT', opened_at=1)
        state = SimpleNamespace(position_sync_ok=True, positions={}, live_micro_paths={'a': track},
            research_account_snapshot=dict(ts_s=5000, symbols=[]))
        with tempfile.TemporaryDirectory() as directory, patch('core.path_archive.write_archive', side_effect=OSError('disk')):
            with self.assertRaises(OSError):
                await archive_inactive_paths(state, directory, now=5000)
            self.assertIs(state.live_micro_paths['a'], track)

    async def test_archive_requires_full_account_proof_and_keeps_manual_positions(self):
        from core.path_archive import archive_inactive_paths
        old = dict(candidate_id='old', symbol='AAA/USDT:USDT', opened_at=1,
                   sparse_samples=[[0, 0], [10, .1]])
        manual = dict(candidate_id='manual', symbol='BBB/USDT:USDT', opened_at=1)
        state = SimpleNamespace(position_sync_ok=True, positions={},
            live_micro_paths={'old': old, 'manual': manual})
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(await archive_inactive_paths(state, directory, now=5000), [])
            state.research_account_snapshot = dict(ts_s=5000, symbols=['BBB/USDT:USDT'])
            self.assertEqual(await archive_inactive_paths(state, directory, now=5000), ['old'])
            self.assertEqual(list(state.live_micro_paths), ['manual'])
            from pathlib import Path
            saved = json.loads(next(Path(directory).glob('*.json')).read_text())
            self.assertEqual(saved['track'], old)
            self.assertFalse(saved['exit_time_known'])

    async def test_unchanged_checkpoint_does_not_write_again(self):
        from core.path_writer import PathWriter
        with tempfile.TemporaryDirectory() as directory:
            current = {'a': {'v': 1}}
            writer = PathWriter({'live': (os.path.join(directory, 'p.json'), lambda: current)})
            try:
                writer.request('live'); await writer.flush()
                writer.request('live'); await writer.flush()
                self.assertEqual(writer.health()['written'], 1)
                self.assertEqual(writer.health()['unchanged'], 1)
                current['a']['v'] = 2
                writer.request('live'); await writer.flush()
                self.assertEqual(writer.health()['written'], 2)
            finally:
                await writer.close()


class AlbumRepairs(unittest.TestCase):
    def test_dashboard_reads_separate_body_and_preserves_old_backend_compatibility(self):
        from core.album_cache import write_album, album_requested
        from services import dashboard
        with tempfile.TemporaryDirectory() as directory, patch.object(dashboard, '_COCKPIT_FILE', os.path.join(directory, 'cockpit.json')):
            legacy = {'live_micro': {'positions': [{'symbol': 'old'}], 'close_count': 2}}
            self.assertEqual(dashboard._live_micro_view(legacy, include_body=True), legacy['live_micro'])
            self.assertFalse(album_requested(directory))
            thin = {'live_micro': dict(storage='separate_v1', snapshot_error='', close_count=2)}
            self.assertNotIn('positions', dashboard._live_micro_view(thin, include_body=False))
            self.assertFalse(album_requested(directory))
            album = dict(positions=[{'symbol': 'new'}], snapshot_ts_s=123)
            write_album(directory, album)
            self.assertEqual(dashboard._live_micro_view(thin, include_body=True)['positions'], album['positions'])
            self.assertTrue(album_requested(directory))

    def test_body_is_separate_and_only_explicit_demand_requests_refresh(self):
        from core.album_cache import (album_summary, write_album, read_album,
                                     album_requested, request_album)
        with tempfile.TemporaryDirectory() as directory:
            album = dict(snapshot_ts_s=123, close_count=2, positions=[{'large': 'x'*10000}])
            thin = album_summary(album)
            self.assertNotIn('positions', thin)
            self.assertEqual(thin['close_count'], 2)
            self.assertFalse(album_requested(directory))
            write_album(directory, album)
            self.assertEqual(read_album(directory), album)
            request_album(directory)
            self.assertTrue(album_requested(directory))


class AlbumLoopRepairs(unittest.IsolatedAsyncioTestCase):
    async def test_idle_page_does_not_query_research_database(self):
        from core.cockpit import live_album_loop
        from unittest.mock import AsyncMock
        with tempfile.TemporaryDirectory() as directory, \
                patch('core.cockpit._SNAP_PATH', os.path.join(directory, 'cockpit.json')), \
                patch('core.cockpit.collect_live_album', new_callable=AsyncMock) as collect, \
                patch('core.cockpit.asyncio.sleep', side_effect=asyncio.CancelledError):
            state = SimpleNamespace()
            with self.assertRaises(asyncio.CancelledError):
                await live_album_loop(state, None)
            collect.assert_not_awaited()
            self.assertEqual(state.live_micro_album_summary['storage'], 'separate_v1')


if __name__ == '__main__':
    unittest.main()
