"""Low-frequency reclamation of unused glibc pages; no trading-state writes.

No Python GC, live-object eviction, allocator tuning, remote-process calls or
forced restarts. Native work runs off the event loop and has a single owner.
malloc_trim can still contend on allocator locks, so idle gates, cooldown and
a cost tripwire are required; a running native call cannot be preempted.
"""
from __future__ import annotations

import asyncio
import ctypes
import math
import os
import time

from services.logger import get_logger

log = get_logger('memory_maintenance')
MIB = 1024 * 1024


class _Mallinfo2(ctypes.Structure):
    _fields_ = [(name, ctypes.c_size_t) for name in (
        'arena', 'ordblks', 'smblks', 'hblks', 'hblkhd', 'usmblks',
        'fsmblks', 'uordblks', 'fordblks', 'keepcost')]


class GlibcHeap:
    """Only operate on this process and only when glibc exposes both APIs."""
    def __init__(self):
        self.supported = False
        self.reason = ''
        try:
            self.libc = ctypes.CDLL(None)
            version = self.libc.gnu_get_libc_version
            version.argtypes = []
            version.restype = ctypes.c_char_p
            self.version = version().decode('ascii')
            self._info = self.libc.mallinfo2
            self._info.argtypes = []
            self._info.restype = _Mallinfo2
            self._trim = self.libc.malloc_trim
            self._trim.argtypes = [ctypes.c_size_t]
            self._trim.restype = ctypes.c_int
            self.page_size = os.sysconf('SC_PAGE_SIZE')
            self.supported = os.path.isfile('/proc/self/statm')
        except (OSError, AttributeError, ValueError) as exc:
            self.reason = type(exc).__name__

    def snapshot(self):
        with open('/proc/self/statm') as file:
            rss = int(file.read().split()[1]) * self.page_size
        info = self._info()
        return dict(rss_bytes=rss, heap_arena_bytes=int(info.arena),
                    heap_free_bytes=int(info.fordblks), heap_inuse_bytes=int(info.uordblks))

    def trim(self):
        return self._trim(0)


def idle_reason(state):
    if not getattr(state, 'startup_ready', False):
        return 'startup_not_ready'
    if not getattr(state, 'market_feed_ok', False):
        return 'market_not_ready'
    if getattr(state, 'positions', None):
        return 'strategy_positions_active'
    if any(getattr(state, key, None) for key in (
            'pending_open_symbols', 'strict_signal_inflight', 'entry_open_owners')):
        return 'entry_inflight'
    queue = getattr(state, 'signal_queue', None)
    if queue is not None and not queue.empty():
        return 'signals_queued'
    lag = getattr(state, 'event_loop_health', None) or {}
    values = [lag.get(k) for k in ('sample_count_60s', 'lag_p95_60s_ms', 'lag_max_60s_ms')]
    if (not all(isinstance(value, (int, float)) and math.isfinite(value) for value in values)
            or values[0] < 30):
        return 'loop_not_sampled'
    if lag.get('lag_p95_60s_ms', 0) > 50 or lag.get('lag_max_60s_ms', 0) > 250:
        return 'loop_busy'
    return ''


class MemoryMaintenance:
    def __init__(self, *, backend=None, clock=time.monotonic, warmup_s=300,
                 cooldown_s=300, no_effect_backoff_s=1800, max_trim_ms=100):
        self.backend = backend if backend is not None else GlibcHeap()
        self.clock = clock
        self.started = clock()
        self.warmup_s, self.cooldown_s = warmup_s, cooldown_s
        self.no_effect_backoff_s = no_effect_backoff_s
        self.max_trim_ms = max_trim_ms
        self.next_attempt = 0.0
        self.inflight = None
        self.disabled_reason = ''
        self.skip_reason = ''
        self.enabled = True
        self.samples = self.attempts = 0
        self.last = None
        self.sampled_at_s = None

    def _work(self, state):
        reason = idle_reason(state)
        if reason:
            return dict(state='worker_busy', reason=reason, trim_return=None,
                        trim_ms=0.0, rss_drop_bytes=0)
        before = self.backend.snapshot()
        result = dict(state='below_threshold', before=before, after=before,
                      trim_return=None, trim_ms=0.0, rss_drop_bytes=0)
        # A high RSS alone is not proof of unused allocator pages.
        if (before['rss_bytes'] < 768*MIB or before['heap_free_bytes'] < 128*MIB
                or before['heap_free_bytes'] < before['heap_arena_bytes'] * .2):
            return result
        # The executor may have queued work or a new entry since the event-loop
        # check. Recheck immediately before native reclaim, without changing it.
        reason = idle_reason(state)
        if reason:
            return {**result, 'state': 'worker_busy', 'reason': reason}
        started = time.perf_counter()
        reclaimed = self.backend.trim()
        elapsed = (time.perf_counter() - started) * 1000
        after = self.backend.snapshot()
        result.update(state='reclaimed' if reclaimed else 'no_effect', after=after,
                      trim_return=int(reclaimed), trim_ms=round(elapsed, 3),
                      rss_drop_bytes=max(0, before['rss_bytes'] - after['rss_bytes']))
        return result

    def _completed(self, job):
        if self.inflight is not job:
            return
        self.inflight = None
        self.sampled_at_s = time.time()
        try:
            result = job.result()
        except (Exception, asyncio.CancelledError) as exc:
            self.disabled_reason = 'native_worker_error:' + type(exc).__name__
            self.last = dict(state='error', error=type(exc).__name__)
            log.warning('内存回收已停用: %s', type(exc).__name__)
            return
        self.samples += 1
        self.last = result
        if result['trim_return'] is None:
            return
        self.attempts += 1
        useful = result['trim_return'] == 1 and result['rss_drop_bytes'] >= 8*MIB
        self.next_attempt = self.clock() + (self.cooldown_s if useful else self.no_effect_backoff_s)
        if result['trim_ms'] > self.max_trim_ms:
            self.disabled_reason = 'trim_cost_exceeded'
            log.warning('内存回收耗时 %.1fms，已停用后续回收', result['trim_ms'])
        log.info('空闲堆页回收 return=%s RSS %.1f→%.1fMiB 耗时=%.1fms',
                 result['trim_return'], result['before']['rss_bytes']/MIB,
                 result['after']['rss_bytes']/MIB, result['trim_ms'])

    async def check(self, state):
        if self.inflight is not None:
            if not self.inflight.done():
                self.skip_reason = 'inflight'
                return
            self._completed(self.inflight)
        if not self.enabled:
            self.skip_reason = 'disabled'
            return
        if not self.backend.supported or self.disabled_reason:
            self.skip_reason = self.disabled_reason or 'unsupported'
            return
        now = self.clock()
        if now - self.started < self.warmup_s:
            self.skip_reason = 'warmup'
            return
        if now < self.next_attempt:
            self.skip_reason = 'cooldown'
            return
        self.skip_reason = idle_reason(state)
        if self.skip_reason:
            return
        job = asyncio.create_task(asyncio.to_thread(self._work, state), name='memory_reclaim_worker')
        self.inflight = job
        job.add_done_callback(self._completed)
        # Cancelling a supervisor waiter must not abandon ownership of C work.
        try:
            await asyncio.shield(job)
        except asyncio.CancelledError:
            raise
        except Exception:
            # The completion owner records and disables the failure. Reading
            # it here also keeps direct callers isolated from native errors.
            self._completed(job)

    def health(self):
        return dict(enabled=self.enabled, supported=self.backend.supported,
                    disabled_reason=self.disabled_reason, skip_reason=self.skip_reason,
                    inflight=self.inflight is not None, samples=self.samples,
                    attempts=self.attempts, sampled_at_s=self.sampled_at_s,
                    next_attempt_in_s=round(max(0, self.next_attempt-self.clock()), 1), last=self.last)


async def memory_maintenance_loop(state, *, interval_s=60):
    owner = getattr(state, 'memory_maintenance', None)
    if owner is None:
        owner = state.memory_maintenance = MemoryMaintenance()
    while True:
        owner.enabled = os.getenv('MEMORY_RECLAIM_ENABLED', 'true').strip().lower() in {
            'true', '1', 'yes', 'on'}
        try:
            await owner.check(state)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # A diagnostic or allocator failure must not escape into trade control.
            owner.disabled_reason = 'maintenance_error:' + type(exc).__name__
            log.warning('内存维护停用: %s', type(exc).__name__)
        await asyncio.sleep(interval_s)
