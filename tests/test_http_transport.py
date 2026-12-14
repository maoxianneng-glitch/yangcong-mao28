import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import aiohttp
import ccxt.pro as ccxtpro

from core.http_transport import force_aiohttp_threaded_resolver
from main import _init_market_exchange, _init_research_exchange


class HttpTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_research_exchange_is_public_and_keyless(self):
        captured = {}
        fake = SimpleNamespace(
            load_markets=AsyncMock(), close=AsyncMock(),
            set_sandbox_mode=lambda _enabled: None,
        )

        def factory(options):
            captured.update(options)
            return fake

        with patch("main.ccxtpro.binanceusdm", side_effect=factory):
            got = await _init_research_exchange(SimpleNamespace(use_testnet=False))

        self.assertIs(got, fake)
        self.assertNotIn("apiKey", captured)
        self.assertNotIn("secret", captured)
        self.assertEqual(captured["options"]["streamLimits"]["future"], 8)
        self.assertEqual(fake.yc_transport_role, "research_public")
        fake.load_markets.assert_awaited_once()

    async def test_market_exchange_is_public_keyless_and_isolated(self):
        captured = {}
        fake = SimpleNamespace(
            load_markets=AsyncMock(), close=AsyncMock(),
            set_sandbox_mode=lambda _enabled: None,
        )

        def factory(options):
            captured.update(options)
            return fake

        with patch("main.ccxtpro.binanceusdm", side_effect=factory):
            got = await _init_market_exchange(SimpleNamespace(use_testnet=False))

        self.assertIs(got, fake)
        self.assertNotIn("apiKey", captured)
        self.assertNotIn("secret", captured)
        self.assertEqual(fake.yc_transport_role, "market_public")
        fake.load_markets.assert_awaited_once()

    async def test_future_connectors_use_threaded_resolver(self):
        force_aiohttp_threaded_resolver()

        connector = aiohttp.TCPConnector()
        try:
            self.assertIsInstance(connector._resolver, aiohttp.ThreadedResolver)
        finally:
            await connector.close()

    async def test_configuration_is_idempotent(self):
        force_aiohttp_threaded_resolver()
        force_aiohttp_threaded_resolver()

        connector = aiohttp.TCPConnector()
        try:
            self.assertIsInstance(connector._resolver, aiohttp.ThreadedResolver)
        finally:
            await connector.close()

    async def test_ccxt_connector_uses_threaded_resolver(self):
        force_aiohttp_threaded_resolver()
        exchange = ccxtpro.binanceusdm({
            "options": {"defaultType": "future"},
        })
        try:
            exchange.open()
            self.assertIsInstance(
                exchange.tcp_connector._resolver,
                aiohttp.ThreadedResolver,
            )
        finally:
            await exchange.close()
