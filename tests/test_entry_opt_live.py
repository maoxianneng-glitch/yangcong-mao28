import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from core.entry_opt_live import LiveEntryFilter, live_filter_config
from core.entry_opt_router import route_entry
from entry_opt_helpers import feed_price_reaction


class LiveFilterTests(unittest.TestCase):
    def setUp(self):
        self.cfg = SimpleNamespace(live_confirmation_policy='QUALITY_PRICE',
                                   live_confirmation_max_push_ratio=0.5,
                                   live_confirmation_reclaim_ratio=0.002)
        self.live = LiveEntryFilter(self.cfg, run_epoch='test')

    def feed(self, until=22000):
        feed_price_reaction(self.live, until_ms=until)

    def test_live_allows_only_selected_and_returns_original(self):
        self.feed()
        row = self.live.evaluate('A', 'c', '100', 22000)
        self.assertEqual(row['quality'][0]['status'], 'selected')
        legacy = row['legacy']
        self.assertIs(route_entry('QUALITY_PRICE', legacy, row['quality'], {'authorized_live': True}), legacy)
        self.assertIsNone(route_entry('QUALITY_PRICE', legacy, [], {'authorized_live': True}))
        with self.assertRaises(ValueError):
            route_entry('FAST_PRICE', legacy, [], {'authorized_live': True})

    def test_missing_stale_gap_and_unfinished_bars_never_allow(self):
        self.assertEqual(self.live.evaluate('A', 'c', '100', 22000)['quality'][0]['status'], 'unknown')
        self.feed()
        self.assertEqual(self.live.evaluate('A', 'c', '100', 25000)['quality'][0]['status'], 'unknown')
        self.live.reset_quotes()
        self.live.ingest_quote('A', 100.3, 100.4, 22000, 22000)
        self.assertEqual(self.live.evaluate('A', 'c', '100', 22000)['quality'][0]['status'], 'unknown')

    def test_snapshot_is_immutable_and_future_data_is_not_used(self):
        self.feed()
        first = self.live.evaluate('A', 'c', '100', 22000)
        self.live.ingest_quote('A', 200, 201, 23000, 23000)
        self.assertEqual(first['evidence']['bid'], '100.39')
        self.assertEqual(first['quality'][0]['status'], 'selected')
        # No API to reuse the old decision ID with improved future evidence.
        second = self.live.evaluate('A', 'c', '100', 23000)
        self.assertNotEqual(first['legacy']['decision_id'], second['legacy']['decision_id'])

    def test_crossed_or_future_quote_cannot_rejuvenate_cache(self):
        self.feed()
        self.live.ingest_quote('A', 103, 102, 22001, 22001)
        self.assertEqual(self.live.evaluate('A', 'c', '100', 22002)['quality'][0]['status'], 'unknown')
        self.live.ingest_quote('A', 101, 102, 23000, 22003)
        self.assertEqual(self.live.evaluate('A', 'c', '100', 22004)['quality'][0]['status'], 'unknown')

    def test_explicit_flow_policy_requires_registered_sell_floor(self):
        self.cfg.live_confirmation_policy = 'QUALITY_PRICE_FLOW'
        with self.assertRaises(ValueError):
            live_filter_config(self.cfg)

    def test_multiple_quotes_at_boundary_preserve_open_and_low(self):
        self.live.ingest_quote('A', 98.99, 99.01, 9900, 9900)
        for bid, ask in [('99.99', '100.01'), ('99.29', '99.31'), ('99.99', '100.01')]:
            self.live.ingest_quote('A', bid, ask, 10000, 10000)
        bar = self.live.series['A']['bar']
        self.assertEqual(bar['mid_open'], '100')
        self.assertEqual(bar['mid_low'], '99.3')

    def test_boundary_recovery_cannot_erase_a_rejecting_recent_drop(self):
        feed_price_reaction(self.live, boundary_prices=('99.3', '100'))
        row = self.live.evaluate('A', 'native', '100', 22000)
        self.assertEqual(row['evidence']['d_prev'], '0.01')
        self.assertEqual(row['evidence']['d_recent'], '0.007')
        self.assertEqual(row['quality'][0]['status'], 'skipped')


class QuoteLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_quote_client_is_public_and_closed_on_cancellation(self):
        from core.entry_opt_live import confirmation_quote_loop
        cfg = SimpleNamespace(live_confirmation_policy='QUALITY_PRICE')
        state = SimpleNamespace(watchlist=['A'], entry_opt_filter=LiveEntryFilter(cfg))
        client = SimpleNamespace(watch_bids_asks=AsyncMock(side_effect=asyncio.CancelledError),
                                 close=AsyncMock())
        with self.assertRaises(asyncio.CancelledError):
            await confirmation_quote_loop(state, cfg, lambda: client)
        client.close.assert_awaited_once()
