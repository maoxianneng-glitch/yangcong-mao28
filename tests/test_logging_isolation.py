"""Real subprocesses: logging globals, threads and atexit must not leak into tests."""
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path


class LoggingIsolationTests(unittest.TestCase):
    def run_case(self, body):
        result = subprocess.run(
            [sys.executable, "-c", textwrap.dedent(body)],
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True, text=True, timeout=15,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_plain_and_third_party_warnings_reach_file_once_without_stderr(self):
        self.run_case('''
            import contextlib, io, logging, tempfile
            from pathlib import Path
            import services.logger as module
            from services.logger import setup_logger, get_logger
            def shutdown_logging():
                if hasattr(module, 'shutdown_logging'):
                    module.shutdown_logging()
                else:
                    module._listener.stop()
                    module._listener = None
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / 'run.log'
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr):
                    setup_logger(str(path))
                    setup_logger(str(path))
                    for name in ['paper_shadow', 'live_micro', 'ccxt.base.exchange', '']:
                        logging.getLogger(name).warning('route-%s apiKey=secret-test', name or 'root')
                    get_logger('engine').warning('route-engine https://api.telegram.org/bot123:FAKE_TOKEN/sendMessage')
                    shutdown_logging()
                output = path.read_text()
                for name in ['paper_shadow', 'live_micro', 'ccxt.base.exchange', 'root', 'engine']:
                    assert output.count('route-' + name) == 1, output
                assert 'secret-test' not in output, output
                assert 'FAKE_TOKEN' not in output, output
                assert not stderr.getvalue(), stderr.getvalue()
        ''')

    def test_slow_file_does_not_stop_async_heartbeat_and_overflow_is_counted(self):
        self.run_case('''
            import asyncio, contextlib, io, logging, tempfile, threading
            import services.logger as module
            entered, release = threading.Event(), threading.Event()
            original_emit = logging.handlers.RotatingFileHandler.emit
            def slow_emit(self, record):
                entered.set()
                assert release.wait(5)
                original_emit(self, record)
            logging.handlers.RotatingFileHandler.emit = slow_emit
            async def run():
                ticks = []
                async def heartbeat():
                    for _ in range(20):
                        await asyncio.sleep(.005)
                        ticks.append(1)
                hb = asyncio.create_task(heartbeat())
                for i in range(200):
                    logging.getLogger('paper_shadow').warning('event %d', i)
                    await asyncio.sleep(0)
                await hb
                assert len(ticks) == 20
            with tempfile.TemporaryDirectory() as tmp:
                stderr = io.StringIO()
                with contextlib.redirect_stderr(stderr):
                    module.setup_logger(tmp + '/slow.log', queue_capacity=8)
                    logging.warning('begin')
                    assert entered.wait(2)
                    asyncio.run(run())
                    health = module.logging_health()
                    assert health['dropped'] > 0, health
                    assert health['queue_depth'] <= 8, health
                    release.set()
                    module.shutdown_logging()
                assert stderr.getvalue() == '', stderr.getvalue()
        ''')

    def test_message_formatting_and_finalizer_logging_run_off_producer_thread(self):
        self.run_case('''
            import logging, tempfile, threading
            from pathlib import Path
            from services.logger import setup_logger, shutdown_logging
            producer = threading.get_ident()
            threads = []
            class Finalizer:
                def __del__(self):
                    logging.getLogger('ccxt.base.exchange').warning('resource-release-warning')
            class Message:
                def __str__(self):
                    threads.append(threading.get_ident())
                    obj = Finalizer()
                    del obj
                    return 'outer-message'
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / 'nested.log'
                setup_logger(str(path))
                logging.getLogger('paper_shadow').warning('%s', Message())
                # Wait until formatting (and its nested warning) finished before shutdown.
                import time
                deadline = time.monotonic() + 3
                while not threads and time.monotonic() < deadline:
                    time.sleep(.01)
                shutdown_logging()
                output = path.read_text()
                assert threads and producer not in threads, threads
                assert 'outer-message' in output and 'resource-release-warning' in output, output
        ''')

    def test_sink_exception_is_counted_and_listener_survives(self):
        self.run_case('''
            import logging, tempfile, time
            import services.logger as module
            original_emit = logging.handlers.RotatingFileHandler.emit
            def broken_once(self, record):
                if record.msg == 'broken':
                    raise OSError('test disk failure')
                original_emit(self, record)
            logging.handlers.RotatingFileHandler.emit = broken_once
            with tempfile.TemporaryDirectory() as tmp:
                module.setup_logger(tmp + '/sink.log')
                logging.warning('broken')
                logging.warning('still-running')
                deadline = time.monotonic() + 3
                while module.logging_health()['write_errors'] == 0 and time.monotonic() < deadline:
                    time.sleep(.01)
                health = module.logging_health()
                assert health['write_errors'] == 1 and health['listener_alive'], health
                module.shutdown_logging()
                assert 'still-running' in open(tmp + '/sink.log').read()
        ''')

    def test_rich_rendering_with_nested_warnings_keeps_async_loop_running(self):
        self.run_case('''
            import asyncio, io, logging, tempfile, threading
            from rich.console import Console
            from rich.live import Live
            from services.logger import setup_logger, shutdown_logging
            class ReleaseWarning:
                def __del__(self):
                    logging.getLogger('ccxt.base.exchange').warning('release-during-render')
            class Renderable:
                def __rich_console__(self, console, options):
                    obj = ReleaseWarning()
                    del obj
                    logging.getLogger('paper_shadow').warning('research-write-failed')
                    yield 'frame'
            async def run():
                console = Console(file=io.StringIO(), force_terminal=True)
                ticks = 0
                # Deliberately retain the old Rich background refresh to stress the
                # new logger boundary. Production live mode no longer starts it.
                with Live(Renderable(), console=console, refresh_per_second=40):
                    for _ in range(40):
                        logging.getLogger('live_micro').warning('main-loop-warning')
                        await asyncio.sleep(.005)
                        ticks += 1
                assert ticks == 40
            with tempfile.TemporaryDirectory() as tmp:
                setup_logger(tmp + '/rich.log')
                asyncio.run(run())
                shutdown_logging()
                output = open(tmp + '/rich.log').read()
                assert 'release-during-render' in output
                assert 'research-write-failed' in output
        ''')

    def test_real_money_tui_is_disabled_even_in_interactive_terminal(self):
        self.run_case('''
            import os
            from types import SimpleNamespace
            from services.tui import tui_allowed
            class Tty:
                def isatty(self): return True
            os.environ.pop('YC_NO_TUI', None)
            assert not tui_allowed(SimpleNamespace(use_testnet=False, dry_run=False), Tty())
            assert tui_allowed(SimpleNamespace(use_testnet=True, dry_run=False), Tty())
            assert tui_allowed(SimpleNamespace(use_testnet=False, dry_run=True), Tty())
            os.environ['YC_NO_TUI'] = '1'
            assert not tui_allowed(SimpleNamespace(use_testnet=True, dry_run=True), Tty())
        ''')


if __name__ == '__main__':
    unittest.main()
