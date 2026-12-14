"""H6：ps 检查失败不得当成主进程死亡去重启。"""
from __future__ import annotations

import unittest
from unittest.mock import MagicMock, patch
import time

from ops.watchdog import (
    auto_restart_process,
    auto_restart_for_uptime,
    check_process,
    dashboard_port,
    ensure_web_ports,
    process_check_failed,
    process_is_alive,
    check_stop_loss_integrity,
)


class WatchdogH6Tests(unittest.TestCase):
    def test_stop_loss_exchange_query_failure_is_reported(self) -> None:
        fake_exchange = MagicMock()
        fake_exchange.fetch_open_orders.side_effect = RuntimeError("api timeout")
        with patch("ops.watchdog._load_positions_map", return_value={
            "AAA/USDT:USDT": {"last_native_sl": 9.0, "opened_at": time.time()},
        }), patch.dict("os.environ", {
            "BINANCE_API_KEY": "test-key", "BINANCE_API_SECRET": "test-secret",
        }), patch("ccxt.binanceusdm", return_value=fake_exchange):
            msg = check_stop_loss_integrity()
        self.assertIsNotNone(msg)
        self.assertIn("无法核验", msg)
        self.assertIn("AAA", msg)

    def test_ps_timeout_is_check_failed_not_death(self) -> None:
        with patch("ops.watchdog.subprocess.run", side_effect=TimeoutError("ps timeout")):
            proc = check_process()
        self.assertTrue(process_check_failed(proc))
        self.assertFalse(process_is_alive(proc))
        self.assertFalse(proc["running"])

    def test_ps_nonzero_is_check_failed(self) -> None:
        fake = MagicMock(returncode=1, stdout="", stderr="ps: error")
        with patch("ops.watchdog.subprocess.run", return_value=fake):
            proc = check_process()
        self.assertTrue(process_check_failed(proc))
        self.assertFalse(process_is_alive(proc))

    def test_empty_ps_success_is_real_death(self) -> None:
        fake = MagicMock(returncode=0, stdout="", stderr="")
        with patch("ops.watchdog.subprocess.run", return_value=fake):
            proc = check_process()
        self.assertFalse(process_check_failed(proc))
        self.assertFalse(process_is_alive(proc))

    def test_found_python_main_is_alive(self) -> None:
        fake = MagicMock(
            returncode=0,
            stdout=" 114113  1-02:00:00  512000 python3 python3 main.py\n",
            stderr="",
        )
        with patch("ops.watchdog.subprocess.run", return_value=fake):
            proc = check_process()
        self.assertTrue(process_is_alive(proc))
        self.assertEqual("114113", proc["pid"])

    def test_check_failed_does_not_call_yc_restart(self) -> None:
        failed = {"running": False, "check_failed": True, "error": "ps timeout"}
        with patch("ops.watchdog.check_process", return_value=failed), \
             patch("ops.watchdog.tg_send") as tg, \
             patch("ops.watchdog.subprocess.run") as run:
            msg = auto_restart_process()
        run.assert_not_called()
        self.assertIsNotNone(msg)
        self.assertIn("检查失败", msg)
        tg.assert_called()

    def test_alive_process_does_not_restart(self) -> None:
        alive = {"running": True, "check_failed": False, "pid": "1", "uptime": "1:00", "mem_mb": 10}
        with patch("ops.watchdog.check_process", return_value=alive), \
             patch("ops.watchdog.subprocess.run") as run:
            msg = auto_restart_process()
        self.assertIsNone(msg)
        run.assert_not_called()

    def test_startup_grace_does_not_restart_even_if_ps_empty(self) -> None:
        import ops.watchdog as wd
        dead = {"running": False, "check_failed": False}
        wd._watchdog_started_ts = time.time()
        try:
            with patch("ops.watchdog.check_process", return_value=dead), \
                 patch("ops.watchdog.subprocess.run") as run, \
                 patch("ops.watchdog.tg_send"):
                msg = auto_restart_process()
            run.assert_not_called()
            self.assertIsNotNone(msg)
            self.assertIn("刚启动", msg)
        finally:
            wd._watchdog_started_ts = 0.0

    def test_crash_restart_detaches_so_yc_restart_cannot_suicide(self) -> None:
        import ops.watchdog as wd
        dead = {"running": False, "check_failed": False}
        alive = {"running": True, "check_failed": False, "pid": "9", "mem_mb": 10.0}
        result = MagicMock(returncode=0, stdout="", stderr="")
        wd._watchdog_started_ts = time.time() - 120
        wd._last_restart_ts = 0.0
        wd._restart_history.clear()
        try:
            with patch("ops.watchdog.check_process", side_effect=[dead, alive]), \
                 patch("ops.watchdog._can_restart_now", return_value=(True, "")), \
                 patch("ops.watchdog.YC_SCRIPT") as script, \
                 patch("ops.watchdog.RESTART_LOCK") as lock, \
                 patch("ops.watchdog.subprocess.run", return_value=result) as run, \
                 patch("ops.watchdog.time.sleep"), \
                 patch("ops.watchdog.tg_send"):
                script.exists.return_value = True
                msg = auto_restart_process()
            self.assertIn("已自动重启", msg)
            self.assertTrue(run.call_args.kwargs.get("start_new_session"))
            self.assertEqual("watchdog_crash", run.call_args.kwargs["env"]["YC_RESTART_REASON"])
            lock.unlink.assert_called()
        finally:
            wd._watchdog_started_ts = 0.0
            wd._last_restart_ts = 0.0
            wd._restart_history.clear()


class WatchdogWebEnsureTests(unittest.TestCase):
    def setUp(self) -> None:
        import ops.watchdog as wd
        wd._last_web_ensure_ts = 0.0

    def test_dashboard_up_does_not_call_yc(self) -> None:
        with patch("ops.watchdog._port_listening", return_value=True), \
             patch("ops.watchdog.subprocess.run") as run:
            msg = ensure_web_ports()
        self.assertIsNone(msg)
        run.assert_not_called()


class WatchdogUptimeRestartSafetyTests(unittest.TestCase):
    def test_never_forces_planned_restart_with_positions(self) -> None:
        alive = {"running": True, "check_failed": False, "uptime": "30-00:00:00"}
        with patch("ops.watchdog.AUTO_RESTART_DAYS", 7), \
             patch("ops.watchdog.check_process", return_value=alive), \
             patch("ops.watchdog._load_positions_map", return_value={"BTC": {}}), \
             patch("ops.watchdog.subprocess.run") as run:
            msg = auto_restart_for_uptime()

        self.assertIsNone(msg)
        run.assert_not_called()

    def test_exchange_position_blocks_restart_when_local_book_is_empty(self) -> None:
        alive = {"running": True, "check_failed": False, "uptime": "30-00:00:00"}
        with patch("ops.watchdog.AUTO_RESTART_DAYS", 7), \
             patch("ops.watchdog.check_process", return_value=alive), \
             patch("ops.watchdog._load_positions_map", return_value={}), \
             patch("ops.watchdog.fetch_balance_and_positions", return_value={
                 "balance": {"total": 10}, "positions": [{"symbol": "BTC"}],
             }), \
             patch("ops.watchdog.subprocess.run") as run:
            msg = auto_restart_for_uptime()

        self.assertIsNone(msg)
        run.assert_not_called()

    def test_exchange_query_failure_blocks_restart(self) -> None:
        alive = {"running": True, "check_failed": False, "uptime": "30-00:00:00"}
        with patch("ops.watchdog.AUTO_RESTART_DAYS", 7), \
             patch("ops.watchdog.check_process", return_value=alive), \
             patch("ops.watchdog._load_positions_map", return_value={}), \
             patch("ops.watchdog.fetch_balance_and_positions", return_value={
                 "balance": None, "positions": [],
             }), \
             patch("ops.watchdog.subprocess.run") as run:
            msg = auto_restart_for_uptime()

        self.assertIsNone(msg)
        run.assert_not_called()

    def test_no_position_restart_uses_scoped_reason_not_auto_confirm(self) -> None:
        alive = {"running": True, "check_failed": False, "uptime": "8-00:00:00"}
        result = MagicMock(returncode=0, stdout="", stderr="")
        with patch("ops.watchdog.AUTO_RESTART_DAYS", 7), \
             patch("ops.watchdog.check_process", side_effect=[alive, alive]), \
             patch("ops.watchdog._load_positions_map", return_value={}), \
             patch("ops.watchdog.fetch_balance_and_positions", return_value={
                 "balance": {"total": 10}, "positions": [],
             }), \
             patch("ops.watchdog._can_restart_now", return_value=(True, "")), \
             patch("ops.watchdog.RESTART_LOCK") as lock, \
             patch("ops.watchdog.subprocess.run", return_value=result) as run, \
             patch("ops.watchdog.time.sleep"), \
             patch("ops.watchdog.tg_send"):
            msg = auto_restart_for_uptime()

        self.assertIn("计划重启完成", msg)
        env = run.call_args.kwargs["env"]
        self.assertEqual("watchdog_uptime", env["YC_RESTART_REASON"])
        self.assertNotIn("YC_AUTO_CONFIRM", env)
        self.assertTrue(run.call_args.kwargs.get("start_new_session"))
        lock.unlink.assert_called()

    def test_dashboard_down_calls_yc_web_not_restart(self) -> None:
        fake = MagicMock(returncode=0, stdout="ok", stderr="")
        ports = iter((False, True))  # before, after
        with patch("ops.watchdog.dashboard_port", return_value=8788), \
             patch("ops.watchdog._port_listening", side_effect=lambda _p: next(ports)), \
             patch("ops.watchdog.RESTART_LOCK") as lock, \
             patch("ops.watchdog.subprocess.run", return_value=fake) as run, \
             patch("ops.watchdog.tg_send"):
            lock.exists.return_value = False
            msg = ensure_web_ports()
        args = run.call_args[0][0]
        self.assertEqual(args[0], "bash")
        self.assertEqual(args[-1], "web")
        self.assertNotIn("restart", args)
        self.assertIn("8788 已拉起", msg)

    def test_dashboard_port_reads_env(self) -> None:
        with patch.dict("os.environ", {"DASHBOARD_PORT": "8788"}):
            self.assertEqual(dashboard_port(), 8788)
        with patch.dict("os.environ", {"DASHBOARD_PORT": "8787"}):
            self.assertEqual(dashboard_port(), 8787)

    def test_restart_lock_skips_web_ensure(self) -> None:
        with patch("ops.watchdog._port_listening", return_value=False), \
             patch("ops.watchdog.RESTART_LOCK") as lock, \
             patch("ops.watchdog.subprocess.run") as run:
            lock.exists.return_value = True
            msg = ensure_web_ports()
        self.assertIsNone(msg)
        run.assert_not_called()
