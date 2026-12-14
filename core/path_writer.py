"""Single async owner for coalesced research checkpoints; no trading access."""
import asyncio
import copy
import time

from core.paper_shadow_path import save_paths


class PathWriter:
    def __init__(self, targets):
        self.targets = targets  # name -> (path, main-loop-only state provider)
        self.pending = set()
        self.wake = asyncio.Event()
        self.idle = asyncio.Event()
        self.idle.set()
        self.closing = False
        self.requested = self.written = self.errors = 0
        self.last_error = ''
        self.failed = set()
        self.last_saved = {}
        self.unchanged = 0
        self.versions = {name: 0 for name in targets}
        self.saved_versions = {name: 0 for name in targets}
        self.task = asyncio.create_task(self._run(), name='live_path_writer')
        self.task.add_done_callback(self._finished)

    def _finished(self, task):
        error = None if task.cancelled() else task.exception()
        if task.cancelled() or error is not None:
            self.errors += 1
            self.last_error = 'writer_cancelled' if task.cancelled() else type(error).__name__
            self.failed.update(self.targets)
        self.idle.set()  # A failed worker must not leave flush() waiting forever.

    def request(self, name):
        if self.closing:
            return False
        if self.task.done():
            self.errors += 1
            self.last_error = 'writer_stopped'
            return False
        self.pending.add(name)
        self.versions[name] += 1
        self.requested += 1
        self.idle.clear()
        self.wake.set()
        return self.versions[name]

    async def _snapshot(self, provider):
        # Tracks freeze atomically, while large collections yield between tracks.
        # The worker thread never receives live mutable state.
        result = {}
        started = time.monotonic()
        for key, row in list((provider() or {}).items()):
            if isinstance(row, dict):
                result[key] = copy.deepcopy(row)
            if time.monotonic()-started >= .003:
                await asyncio.sleep(0)
                started = time.monotonic()
        return result

    async def _run(self):
        while True:
            await self.wake.wait()
            self.wake.clear()
            while self.pending:
                name = sorted(self.pending)[0]
                self.pending.remove(name)
                version = self.versions[name]
                path, provider = self.targets[name]
                try:
                    frozen = await self._snapshot(provider)
                    if name in self.last_saved and frozen == self.last_saved[name] and name not in self.failed:
                        self.saved_versions[name] = version
                        self.unchanged += 1
                        continue
                    saved = await asyncio.to_thread(save_paths, frozen, path=path)
                    if not saved:
                        raise OSError('path checkpoint save failed')
                    self.written += 1
                    self.last_saved[name] = frozen
                    self.saved_versions[name] = version
                    self.failed.discard(name)
                except Exception as exc:
                    self.errors += 1
                    self.last_error = type(exc).__name__
                    self.failed.add(name)
            self.idle.set()
            if self.closing:
                return

    async def flush(self):
        await self.idle.wait()
        return not self.failed

    async def close(self, timeout_s=3):
        if self.task.done():
            self.closing = True
            return not self.failed and not self.task.cancelled() and self.task.exception() is None
        if not self.closing:
            for name in self.targets:
                self.request(name)
            self.closing = True
            self.wake.set()
        if self.task.cancelled():
            return False
        try:
            await asyncio.wait_for(asyncio.shield(self.task), timeout_s)
        except asyncio.TimeoutError:
            return False  # The single owner can finish; do not start a second writer.
        except asyncio.CancelledError:
            if self.task.cancelled():
                return False
            raise
        return not self.failed

    def health(self):
        return dict(requested=self.requested, written=self.written, unchanged=self.unchanged, errors=self.errors,
                    pending=len(self.pending), running=not self.task.done(),
                    closing=self.closing, last_error=self.last_error,
                    failed=sorted(self.failed))
