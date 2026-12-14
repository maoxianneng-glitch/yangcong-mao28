import asyncio
import threading
import unittest
from types import SimpleNamespace

from core.memory_maintenance import MemoryMaintenance

MIB = 1024 * 1024


def idle_state():
    return SimpleNamespace(startup_ready=True, market_feed_ok=True, positions={},
        pending_open_symbols=set(), strict_signal_inflight=set(), entry_open_owners={},
        signal_queue=asyncio.Queue(), event_loop_health={
            'sample_count_60s': 60, 'lag_p95_60s_ms': 1, 'lag_max_60s_ms': 5})


class Backend:
    supported = True
    def __init__(self, *, rss=1400*MIB, free=800*MIB, drop=600*MIB):
        self.rss, self.free, self.drop, self.calls = rss, free, drop, 0
    def snapshot(self):
        return dict(rss_bytes=self.rss, heap_free_bytes=self.free,
                    heap_arena_bytes=1000*MIB, heap_inuse_bytes=200*MIB)
    def trim(self):
        self.calls += 1
        self.rss -= self.drop
        return int(self.drop > 0)


class MemoryMaintenanceTests(unittest.IsolatedAsyncioTestCase):
    def owner(self, backend=None, **kwargs):
        return MemoryMaintenance(backend=backend or Backend(), warmup_s=0, **kwargs)

    async def test_reclaims_only_free_allocator_pages_without_changing_trading_state(self):
        backend = Backend(); owner = self.owner(backend); state = idle_state()
        positions = state.positions
        await owner.check(state)
        self.assertEqual(backend.calls, 1)
        self.assertEqual(owner.health()['last']['rss_drop_bytes'], 600*MIB)
        self.assertIs(state.positions, positions)
        self.assertTrue(state.startup_ready)
        self.assertTrue(state.market_feed_ok)
        self.assertTrue(state.signal_queue.empty())

    async def test_low_rss_or_low_free_heap_never_trims(self):
        for backend in (Backend(rss=500*MIB), Backend(free=32*MIB)):
            owner = self.owner(backend)
            await owner.check(idle_state())
            self.assertEqual(backend.calls, 0)

    async def test_busy_entry_position_or_stale_market_prevents_native_work(self):
        for field,value in [('positions',{'A':object()}), ('pending_open_symbols',{'A'}),
                            ('entry_open_owners',{'A':object()}), ('strict_signal_inflight',{'A'}),
                            ('startup_ready',False), ('market_feed_ok',False)]:
            owner = self.owner(); state = idle_state(); setattr(state,field,value)
            await owner.check(state)
            self.assertEqual(owner.health()['samples'], 0, field)

    async def test_queued_signal_and_existing_loop_lag_prevent_trim(self):
        for mode in ('signal','lag','not_sampled','unknown_lag'):
            owner = self.owner(); state = idle_state()
            if mode=='signal':state.signal_queue.put_nowait(object())
            elif mode=='lag':state.event_loop_health['lag_max_60s_ms']=500
            elif mode=='unknown_lag':state.event_loop_health['lag_p95_60s_ms']=None
            else:state.event_loop_health={}
            await owner.check(state)
            self.assertEqual(owner.backend.calls,0)

    async def test_warmup_and_cooldown_prevent_repeated_reclaim(self):
        clock=[1000.0]; backend=Backend()
        owner=MemoryMaintenance(backend=backend,clock=lambda:clock[0],warmup_s=300)
        await owner.check(idle_state());self.assertEqual(backend.calls,0)
        clock[0]+=300
        await owner.check(idle_state());self.assertEqual(backend.calls,1)
        await owner.check(idle_state());self.assertEqual(backend.calls,1)

    async def test_no_effect_uses_long_backoff(self):
        backend=Backend(drop=0);clock=[0.0]
        owner=self.owner(backend,clock=lambda:clock[0])
        await owner.check(idle_state())
        clock[0]=600
        await owner.check(idle_state())
        self.assertEqual(backend.calls,1)
        self.assertEqual(owner.health()['last']['state'],'no_effect')

    async def test_backend_error_disables_reclaim_without_raising_into_trading(self):
        class Broken(Backend):
            def trim(self):raise OSError('test allocator unavailable')
        owner=self.owner(Broken());state=idle_state()
        await owner.check(state)
        self.assertIn('OSError',owner.health()['disabled_reason'])
        self.assertTrue(state.startup_ready)

    async def test_entry_arriving_during_sampling_prevents_reclaim(self):
        state=idle_state()
        class NewEntry(Backend):
            def snapshot(self):
                state.pending_open_symbols.add('A')
                return super().snapshot()
        owner=self.owner(NewEntry())
        await owner.check(state)
        self.assertEqual(owner.backend.calls,0)
        self.assertEqual(owner.health()['last']['state'],'worker_busy')

    async def test_unsupported_platform_is_visible_and_inactive(self):
        backend=Backend();backend.supported=False
        owner=self.owner(backend)
        await owner.check(idle_state())
        self.assertEqual(backend.calls,0)
        self.assertFalse(owner.health()['supported'])

    async def test_slow_native_call_disables_further_reclaim(self):
        import time
        class SlowNative(Backend):
            def trim(self):
                time.sleep(.01)
                return super().trim()
        owner=self.owner(SlowNative(),max_trim_ms=1)
        await owner.check(idle_state())
        self.assertEqual(owner.health()['disabled_reason'],'trim_cost_exceeded')

    async def test_cancelled_waiter_cannot_start_a_second_native_call(self):
        entered,release=threading.Event(),threading.Event()
        class Slow(Backend):
            def trim(self):
                entered.set();release.wait(2)
                return super().trim()
        owner=self.owner(Slow());state=idle_state()
        task=asyncio.create_task(owner.check(state))
        try:
            self.assertTrue(await asyncio.to_thread(entered.wait,1))
            task.cancel();await asyncio.gather(task,return_exceptions=True)
            job=owner.inflight
            await owner.check(state)
            self.assertIs(owner.inflight,job)
            release.set()
            await asyncio.shield(job)
            await asyncio.sleep(0)
            self.assertEqual(owner.backend.calls,1)
        finally:
            release.set()
