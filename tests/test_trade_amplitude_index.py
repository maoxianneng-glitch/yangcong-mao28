from collections import deque
import random
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from core.config import Config
from core.engine import CoinEngine
from core.microstructure import MicrostructureResearchObserver
from core.paper_shadow import amp1_from_trades
from core.state import AppState
from core.trade_amplitude import TradeAmplitudeIndex


class AmplitudeIndexTests(unittest.TestCase):
    def test_random_append_eviction_and_backward_queries_match_original_exactly(self):
        rng = random.Random(45)
        rows, index = deque(), TradeAmplitudeIndex()
        for n in range(2500):
            ts = 100 + n*.027 + rng.choice([0, .001, .002])
            row = dict(timestamp=ts, price=rng.randint(900, 1100)/10)
            rows.append(row); index.append(row)
            cutoff = ts-rng.choice([10, 30, 90])
            while rows and rows[0]['timestamp'] < cutoff:
                index.popleft(rows.popleft())
            if n % 17 == 0:
                self.assertTrue(index.matches(rows))
                for now in [ts+.123, ts-.1, ts+80, ts]:
                    self.assertEqual(index.amplitude(now), amp1_from_trades(rows, now_ts=now))

    def test_boundaries_duplicate_prices_clear_and_small_samples(self):
        rows, index = deque(), TradeAmplitudeIndex()
        for ts, price in [(1, 100), (1.001, 95), (1.001, 95), (60, 105), (61, 99)]:
            row = dict(timestamp=ts, price=price); rows.append(row); index.append(row)
        for now in [60.9999, 61, 61.0001, 62, 121]:
            self.assertEqual(index.amplitude(now), amp1_from_trades(rows, now_ts=now))
        index.clear(); self.assertTrue(index.matches(deque()))
        self.assertIsNone(index.amplitude(0))

    def test_real_ingestion_uses_index_and_external_deques_use_legacy_fallback(self):
        cfg, state = Config(), AppState()
        eng = CoinEngine('A/USDT:USDT', cfg, state)
        with patch.object(eng, '_get_window', return_value=90):
            for n in range(250):
                eng._on_trade(dict(id=str(n), timestamp=100000+n*500,
                    price=100+n%9, amount=1, side='buy'), evaluate=False)
        expected = amp1_from_trades(eng.trades_q, now_ts=224.5)
        with patch('core.paper_shadow.amp1_from_trades', side_effect=AssertionError('full scan')):
            self.assertEqual(eng._raw_trade_amplitude(224.5), expected)
        eng.trades_q = deque([dict(timestamp=200, price=100), dict(timestamp=201, price=102)])
        self.assertEqual(eng._raw_trade_amplitude(201), .02)
        eng.handle_stream_gap()
        self.assertTrue(eng._amp_index.matches(eng.trades_q))

    def test_unsupported_order_or_price_invalidates_fast_path(self):
        for second in [dict(timestamp=.1, price=101), dict(timestamp=2, price=float('inf'))]:
            index = TradeAmplitudeIndex()
            index.append(dict(timestamp=.2, price=100))
            index.append(second)
            self.assertFalse(index.valid)
            self.assertFalse(index.buckets)

    def test_hires_reclaim_retains_original_earliest_low_semantics(self):
        samples = [(n*25, 100+(n%13), 'buy', 1) for n in range(600)]
        samples[-40] = (samples[-40][0], 90, 'sell', 1)
        samples[-20] = (samples[-20][0], 90, 'sell', 1)
        item = SimpleNamespace(hires=deque(samples), last_event_ts_ms=samples[-1][0])
        recent = [(t,p) for t,p,*_ in samples if t >= item.last_event_ts_ms-3000 and p>0]
        pos = min(range(len(recent)), key=lambda i:recent[i][1])
        low = recent[pos][1]
        expected = (max(p for _,p in recent[pos:])-low)/low
        result = MicrostructureResearchObserver._hires_reclaim(None, item)
        self.assertEqual(result, dict(reclaim_3s_ratio=expected, reclaim_hires_low=low))
