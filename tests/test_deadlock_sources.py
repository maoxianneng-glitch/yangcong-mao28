import asyncio
import os
import sqlite3
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from core.paper_micro_v4 import build_event_row
from core.shadow import ResearchStore
from core.state import AppState
from core.trade_feed import TradeFeedSupervisor

LOCK = {"strategy": "r45", "config_hash_schema": "trading_cfg_v1",
        "config_hash": "test", "code_version": "test", "collection_started_ts_s": 1700000000.0}


def path_event(variant):
    return build_event_row({
        "event": "path_complete", "candidate_id": "same-candidate",
        "symbol": "TEST/USDT:USDT", "book_source": "live", "variant": variant,
        "entry_price": 10, "event_ts_s": 1700003600.0,
        "capture_started_ts_s": 1700003600.0, "capture_completed_ts_s": 1700003600.0,
        "scheduled_offset_s": 3600.0, "actual_offset_s": 3600.0,
        "source_event_id": "source-" + variant,
        "micro_snapshot": {"entry_path_contract": "live_decision_path_v1"},
    }, lock=LOCK)


class PathIdentityTests(unittest.TestCase):
    def test_signal_reject_and_fill_paths_coexist_and_each_is_idempotent(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ResearchStore(os.path.join(tmp, "shadow.db"), buffered_writes=False)
            try:
                for variant in ["entry_decision_signal", "entry_decision_reject", ""]:
                    row = path_event(variant)
                    self.assertEqual(store.record_paper_micro_event_confirmed(row), 1, variant)
                    self.assertEqual(store.record_paper_micro_event_confirmed(row), 0)
                    self.assertTrue(store.paper_micro_event_exists(row["event_id"]))
                self.assertEqual(store._conn.execute("SELECT COUNT(*) FROM paper_micro_events").fetchone()[0], 3)
            finally:
                store.close()

    def test_legacy_index_migration_preserves_existing_event_and_accepts_other_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "shadow.db")
            store = ResearchStore(path, buffered_writes=False)
            row = path_event("entry_decision_signal")
            store.record_paper_micro_event_confirmed(row)
            before = store._conn.execute("SELECT * FROM paper_micro_events").fetchall()
            store._conn.execute("DROP INDEX IF EXISTS idx_paper_micro_event_identity_epoch_v3")
            store._conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_paper_micro_event_identity_epoch_v2 ON paper_micro_events(book_source,candidate_id,event_kind,scheduled_offset_s,collection_started_ts_s)")
            store._conn.commit()
            store.close()
            reopened = ResearchStore(path, buffered_writes=False)
            try:
                self.assertEqual(reopened._conn.execute("SELECT * FROM paper_micro_events").fetchall(), before)
                self.assertEqual(reopened.record_paper_micro_event_confirmed(path_event("entry_decision_reject")), 1)
                # Non-path event identities must retain their original uniqueness.
                a = dict(row, event_id="open-a", event_kind="open", scheduled_offset_s=0)
                b = dict(a, event_id="open-b")
                self.assertEqual(reopened.record_paper_micro_event_confirmed(a), 1)
                self.assertEqual(reopened.record_paper_micro_event_confirmed(b), 0)
            finally:
                reopened.close()


class ClientReleaseTests(unittest.IsolatedAsyncioTestCase):
    async def test_ws_close_timeout_still_releases_owned_http_resources(self):
        class Session:
            closed = False
            async def close(self): self.closed = True
        class Client:
            own_session = True
            def __init__(self):
                self.session = Session()
                self.connector_closed = False
                self.proxies_closed = False
            async def close(self):
                await asyncio.Event().wait()  # CCXT waits for WS before HTTP close.
            async def close_connector(self): self.connector_closed = True
            async def close_proxy_sessions(self): self.proxies_closed = True
        client = Client()
        session = client.session
        feed = TradeFeedSupervisor(AppState(), SimpleNamespace(), client)
        with patch("core.trade_feed.CLIENT_CLOSE_TIMEOUT_S", .01):
            await asyncio.wait_for(feed._close_quiet(client), .5)
        self.assertTrue(session.closed)
        self.assertIsNone(client.session)
        self.assertTrue(client.connector_closed)
        self.assertTrue(client.proxies_closed)

    async def test_shared_http_session_is_not_closed_by_fallback(self):
        class Session:
            closed = False
            async def close(self): self.closed = True
        client = SimpleNamespace(own_session=False, session=Session())
        async def failed_close(): raise RuntimeError("broken WS")
        client.close = failed_close
        feed = TradeFeedSupervisor(AppState(), SimpleNamespace(), client)
        await feed._close_quiet(client)
        self.assertFalse(client.session.closed)


if __name__ == "__main__":
    unittest.main()
