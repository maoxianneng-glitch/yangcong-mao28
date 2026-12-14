import asyncio
import copy
import os
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from core.cockpit import build_snapshot
from core.executor import _guarded_open, _spawn_guarded_open, _EntryOpenReservation, executor_loop
from core.oms import OrderManager, OrderStateUnknown
from entry_opt_helpers import confirmation_engine, emit_confirmation, SYMBOL


def reserved_signal():
    eng = confirmation_engine()
    eng.cfg.paper_trading_enabled = False
    eng.cfg.live_abs_use_amp_strict = True
    eng.state.startup_ready = True
    eng.state.save_positions = Mock(return_value=True)
    eng.state.latch_strict_drop_episode(
        SYMBOL, 'episode', amplitude=.21, event_ts_s=10, price=100)
    emit_confirmation(eng)
    signal = eng.state.signal_queue.get_nowait()
    assert eng.state.strict_signal_inflight[SYMBOL] == signal.candidate_id
    return eng, signal


class ExecutorReservationTests(unittest.IsolatedAsyncioTestCase):
    def assert_released(self, state):
        self.assertNotIn(SYMBOL, state.strict_signal_inflight)
        self.assertNotIn(SYMBOL, state.pending_open_symbols)
        self.assertNotIn('r45:' + SYMBOL, state.pending_entry_risk_by_key)
        self.assertFalse(state.entry_open_owners)

    async def test_preflight_exception_releases_strict_candidate(self):
        eng, signal = reserved_signal()
        eng.state.decide_breadth_ladder = Mock(side_effect=RuntimeError('injected'))
        with self.assertRaisesRegex(RuntimeError, 'injected'):
            await _guarded_open(None, eng.state, eng.cfg, signal, None)
        self.assert_released(eng.state)
        self.assertFalse(eng._strict_symbol_busy())

    async def test_risk_computation_exception_releases_candidate(self):
        eng, signal = reserved_signal()
        with patch('core.executor.build_portfolio_risk_snapshot', side_effect=RuntimeError('risk failed')):
            with self.assertRaises(RuntimeError):
                await _guarded_open(None, eng.state, eng.cfg, signal, None)
        self.assert_released(eng.state)

    async def test_exception_immediately_after_pending_claim_releases_owned_risk(self):
        eng, signal = reserved_signal()
        def timing(_state, _signal, name, **_kwargs):
            if name == 'executor_risk_passed':
                raise RuntimeError('after pending claim')
        with patch('core.executor._research_entry_timing', side_effect=timing):
            with self.assertRaises(RuntimeError):
                await _guarded_open(None, eng.state, eng.cfg, signal, None)
        self.assert_released(eng.state)

    async def test_cancel_waiting_for_state_lock_does_not_wait_for_cleanup_lock(self):
        eng, signal = reserved_signal()
        await eng.state.lock.acquire()
        try:
            task = asyncio.create_task(_guarded_open(None, eng.state, eng.cfg, signal, None))
            await asyncio.sleep(0)
            self.assertTrue(eng.state.entry_open_owners)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await asyncio.wait_for(task, .2)
            self.assert_released(eng.state)
        finally:
            eng.state.lock.release()

    async def test_cancel_before_coroutine_starts_releases_preclaimed_owner(self):
        eng, signal = reserved_signal()
        task = _spawn_guarded_open(None, eng.state, eng.cfg, signal, None)
        task.cancel()  # No event-loop turn has been given to the coroutine.
        await asyncio.gather(task, return_exceptions=True)
        self.assert_released(eng.state)
        self.assertNotIn(task, eng.state.background_tasks)

    async def test_task_creation_failure_releases_candidate(self):
        eng, signal = reserved_signal()
        with patch('core.executor._spawn_background', side_effect=RuntimeError('spawn failed')):
            with self.assertRaises(RuntimeError):
                _spawn_guarded_open(None, eng.state, eng.cfg, signal, None)
        self.assert_released(eng.state)

    async def test_real_queue_consumer_uses_owned_task_and_survives_rejection(self):
        eng, signal = reserved_signal()
        signal.created_at = time.time()
        eng.state.signal_queue.put_nowait(signal)
        checked = asyncio.Event()
        async def reject(*_a, **_kw):
            checked.set()
            return False, 'queue integration rejection'
        with patch('core.executor._check_entry_liquidity', new=reject):
            task = asyncio.create_task(executor_loop(None, eng.state, eng.cfg))
            try:
                await asyncio.wait_for(checked.wait(), 2)
                deadline = time.monotonic() + 2
                while eng.state.entry_open_owners and time.monotonic() < deadline:
                    await asyncio.sleep(.001)
                self.assertFalse(task.done())
                self.assertTrue(eng.state.signal_queue.empty())
                self.assert_released(eng.state)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_duplicate_tasks_cannot_release_active_attempt_or_pending_risk(self):
        eng, signal = reserved_signal()
        entered = asyncio.Event()
        async def waiting(*_a, **_kw):
            entered.set()
            await asyncio.Event().wait()
        with patch('core.executor._check_entry_liquidity', new=waiting):
            task = _spawn_guarded_open(None, eng.state, eng.cfg, signal, None)
            try:
                await asyncio.wait_for(entered.wait(), 2)
                row = eng.state.pending_entry_risk_by_key['r45:' + SYMBOL]
                self.assertIsNone(_spawn_guarded_open(None, eng.state, eng.cfg, signal, None))
                await _guarded_open(None, eng.state, eng.cfg, copy.copy(signal), None)
                other = copy.copy(signal)
                other.candidate_id = 'other-candidate'
                other.strict_episode_id = ''
                await _guarded_open(None, eng.state, eng.cfg, other, None)
                self.assertIs(eng.state.pending_entry_risk_by_key['r45:' + SYMBOL], row)
                self.assertIn(SYMBOL, eng.state.pending_open_symbols)
                self.assertEqual(eng.state.strict_signal_inflight[SYMBOL], signal.candidate_id)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assert_released(eng.state)

    async def test_early_rejection_preserves_pending_owned_by_another_attempt(self):
        eng, signal = reserved_signal()
        other = {'margin_usdt': 123}
        eng.state.pending_open_symbols.add(SYMBOL)
        eng.state.pending_entry_risk_by_key['r45:' + SYMBOL] = other
        eng.state.decide_breadth_ladder = Mock(side_effect=RuntimeError('before ownership'))
        with self.assertRaises(RuntimeError):
            await _guarded_open(None, eng.state, eng.cfg, signal, None)
        self.assertIn(SYMBOL, eng.state.pending_open_symbols)
        self.assertIs(eng.state.pending_entry_risk_by_key['r45:' + SYMBOL], other)
        self.assertNotIn(SYMBOL, eng.state.strict_signal_inflight)

    async def test_old_owner_release_is_idempotent_and_cannot_remove_replacement(self):
        eng, signal = reserved_signal()
        old = _EntryOpenReservation.claim(eng.state, signal)
        old.claim_pending({'margin_usdt': 1})
        old.release()
        new = _EntryOpenReservation.claim(eng.state, signal)
        new.claim_pending({'margin_usdt': 2})
        old.release()
        self.assertIs(eng.state.entry_open_owners[new.key], new)
        self.assertEqual(eng.state.pending_entry_risk_by_key[new.risk_key]['margin_usdt'], 2)
        self.assertIn(SYMBOL, eng.state.pending_open_symbols)
        new.release()
        self.assert_released(eng.state)

    async def test_normal_rejection_and_success_preserve_original_entry_flow(self):
        for allowed in (False, True):
            with self.subTest(allowed=allowed):
                eng, signal = reserved_signal()
                episode_before = copy.deepcopy(eng.state.strict_drop_episodes[SYMBOL])
                opened = AsyncMock()
                with patch('core.executor._check_entry_liquidity', new=AsyncMock(return_value=(allowed, 'test'))), \
                     patch('core.executor._open_position', new=opened):
                    await _guarded_open(None, eng.state, eng.cfg, signal, None)
                self.assertEqual(opened.await_count, int(allowed))
                if allowed:
                    self.assertIs(opened.call_args.args[3], signal)
                self.assert_released(eng.state)
                self.assertEqual(eng.state.strict_drop_episodes[SYMBOL], episode_before)

    async def test_background_exception_is_retrieved_and_logged_after_cleanup(self):
        eng, signal = reserved_signal()
        eng.state.decide_breadth_ladder = Mock(side_effect=RuntimeError('test task error'))
        with patch('core.executor.log.error') as logged:
            task = _spawn_guarded_open(None, eng.state, eng.cfg, signal, None)
            await asyncio.gather(task, return_exceptions=True)
        self.assert_released(eng.state)
        logged.assert_called_once()

    async def test_cancellation_keeps_unresolved_order_and_blocks_new_risk(self):
        eng, signal = reserved_signal()
        entered = asyncio.Event()
        async def pending_order(*_a, **_kw):
            entered.set()
            await asyncio.Event().wait()
        exchange = SimpleNamespace(create_order=AsyncMock(side_effect=pending_order))
        with tempfile.TemporaryDirectory() as directory:
            oms = OrderManager(os.path.join(directory, 'oms.sqlite'), state=eng.state)
            eng.state.oms = oms
            async def submitted(*_a, **_kw):
                await oms.submit(exchange, SYMBOL, 'market', 'buy', 1, role='entry_market',
                                 candidate_id=signal.candidate_id, idempotency_key='isolated-order')
            try:
                with patch('core.executor._check_entry_liquidity', new=AsyncMock(return_value=(True, ''))), \
                     patch('core.executor._open_position', new=submitted):
                    task = _spawn_guarded_open(exchange, eng.state, eng.cfg, signal, None)
                    await asyncio.wait_for(entered.wait(), 2)
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                self.assert_released(eng.state)
                self.assertEqual(oms.metrics()['unresolved'], 1)
                with self.assertRaises(OrderStateUnknown):
                    await oms.submit(exchange, SYMBOL, 'market', 'buy', 1, role='entry_market',
                                     candidate_id='different', idempotency_key='different-order')
                self.assertEqual(exchange.create_order.await_count, 1)
            finally:
                oms.close()

    async def test_cockpit_exposes_transient_owners_and_strict_reservations(self):
        eng, signal = reserved_signal()
        eng.state.entry_opt_writer.health.return_value = dict(
            running=True, errors=0, dropped=0, queue_depth=0, queue_capacity=1024)
        reservation = _EntryOpenReservation.claim(eng.state, signal)
        try:
            snapshot = build_snapshot(eng.state, eng.cfg, live_micro_album={})
            self.assertEqual(snapshot['queues']['r45_strict_inflight'], 1)
            self.assertEqual(snapshot['queues']['r45_open_tasks'], 1)
        finally:
            reservation.release()
