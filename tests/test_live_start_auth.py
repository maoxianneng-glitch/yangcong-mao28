from __future__ import annotations

import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from core.live_start_auth import (
    consume_start_ticket,
    grant_restart_lease,
    grant_telegram_restart_ticket,
    issue_start_ticket,
    refresh_restart_lease,
    restart_lease_active,
    revoke_restart_lease,
)


class LiveStartAuthTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
        self.boot_id_path = root / "boot-id"
        self.boot_id_path.write_text("boot-a", encoding="utf-8")
        self.env = patch.dict(os.environ, {
            "YC_LIVE_START_AUTH_PATH": str(root / "auth.json"),
            "YC_LIVE_RESTART_LEASE_PATH": str(root / "lease.json"),
            "YC_TELEGRAM_RESTART_TICKET_PATH": str(root / "telegram-ticket.json"),
            "YC_BOOT_ID_PATH": str(self.boot_id_path),
        })
        self.env.start()

    def tearDown(self) -> None:
        revoke_restart_lease()
        self.env.stop()
        self.tmp.cleanup()

    def test_ticket_is_one_shot(self) -> None:
        grant_restart_lease()
        issue_start_ticket("operator")

        self.assertEqual("operator", consume_start_ticket())
        self.assertIsNone(consume_start_ticket())

    def test_consume_without_ticket_is_rejected(self) -> None:
        self.assertIsNone(consume_start_ticket())

    def test_watchdog_cannot_issue_without_operator_lease(self) -> None:
        with self.assertRaises(PermissionError):
            issue_start_ticket("watchdog_crash")

    def test_watchdog_ticket_requires_active_lease_at_consume_time(self) -> None:
        grant_restart_lease()
        self.assertTrue(restart_lease_active())
        issue_start_ticket("watchdog_crash")
        revoke_restart_lease()

        self.assertIsNone(consume_start_ticket())

    def test_watchdog_ticket_succeeds_inside_lease(self) -> None:
        grant_restart_lease()
        issue_start_ticket("watchdog_uptime")

        self.assertEqual("watchdog_uptime", consume_start_ticket())

    def test_telegram_cannot_issue_without_confirm_ticket(self) -> None:
        with self.assertRaises(PermissionError):
            issue_start_ticket("telegram_operator")

    def test_telegram_confirm_ticket_is_one_shot(self) -> None:
        grant_telegram_restart_ticket()
        issue_start_ticket("telegram_operator")

        self.assertEqual("telegram_operator", consume_start_ticket())
        with self.assertRaises(PermissionError):
            issue_start_ticket("telegram_operator")

    def test_expired_telegram_confirm_ticket_is_rejected(self) -> None:
        grant_telegram_restart_ticket()
        with patch("core.live_start_auth.time.time", return_value=10_000_000.0):
            with self.assertRaises(PermissionError):
                issue_start_ticket("telegram_operator")

    def test_lease_is_bound_to_boot_and_fresh_heartbeat(self) -> None:
        grant_restart_lease()
        self.assertTrue(restart_lease_active())
        self.boot_id_path.write_text("boot-b", encoding="utf-8")
        self.assertFalse(restart_lease_active())

    def test_refresh_keeps_authorized_session_alive(self) -> None:
        grant_restart_lease()
        self.assertTrue(refresh_restart_lease())
        self.assertTrue(restart_lease_active())

    def test_stale_heartbeat_expires_lease(self) -> None:
        grant_restart_lease()
        with patch("core.live_start_auth.time.time", return_value=time.time() + 7201):
            self.assertFalse(restart_lease_active())


class RestartScriptSafetyTests(unittest.TestCase):
    def test_restart_validates_token_before_stopping_old_main(self) -> None:
        yc_path = Path(__file__).resolve().parents[1] / "yc"
        source = yc_path.read_text(encoding="utf-8")
        restart = source.split("  restart)", 1)[1].split("  log)", 1)[0]

        self.assertLess(
            restart.index("_prepare_live_start_ticket || exit 1"),
            restart.index("_kill_all_main"),
        )
        self.assertIn("_start_tmux_with_ticket || exit 1", restart)
        self.assertNotIn("YC_AUTO_CONFIRM", restart)
        self.assertNotIn("YC_LIVE_START_TOKEN", restart)

    def test_watchdog_uses_detached_tmux_session(self) -> None:
        yc_path = Path(__file__).resolve().parents[1] / "yc"
        source = yc_path.read_text(encoding="utf-8")
        start_watchdog = source.split("_start_watchdog()", 1)[1].split(
            "_start_tmux_with_ticket()", 1
        )[0]

        self.assertIn('SESSION_WATCHDOG="yc-watchdog"', source)
        self.assertIn('tmux new-session -d -s "$SESSION_WATCHDOG"', start_watchdog)
        self.assertNotIn("nohup python3 -u ops/watchdog.py", start_watchdog)


if __name__ == "__main__":
    unittest.main()
