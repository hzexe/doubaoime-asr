"""Fair, bounded, process-local admission control for ASR work."""

from __future__ import annotations

import asyncio
from collections import deque
from contextlib import asynccontextmanager
from typing import AsyncIterator


class SchedulerError(RuntimeError):
    """Base class for deterministic scheduler admission failures."""


class SchedulerQueueFull(SchedulerError):
    """The configured waiting queue has no remaining capacity."""


class SchedulerQueueTimeout(SchedulerError):
    """A task did not acquire an execution slot before its queue deadline."""


class TaskScheduler:
    """FIFO scheduler for one process; it does not coordinate other workers."""

    def __init__(
        self,
        *,
        max_concurrency: int = 1,
        max_queue: int = 32,
        queue_timeout_seconds: float = 30.0,
    ) -> None:
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be at least 1")
        if max_queue < 0:
            raise ValueError("max_queue must not be negative")
        if queue_timeout_seconds < 0:
            raise ValueError("queue_timeout_seconds must not be negative")

        self.max_concurrency = max_concurrency
        self.max_queue = max_queue
        self.queue_timeout_seconds = queue_timeout_seconds
        self._active = 0
        self._waiters: deque[asyncio.Future[bool]] = deque()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        loop = asyncio.get_running_loop()
        async with self._lock:
            if self._active < self.max_concurrency and not self._waiters:
                self._active += 1
                return
            if len(self._waiters) >= self.max_queue:
                raise SchedulerQueueFull("ASR scheduler queue is full")
            waiter: asyncio.Future[bool] = loop.create_future()
            self._waiters.append(waiter)

        try:
            await asyncio.wait_for(
                asyncio.shield(waiter), timeout=self.queue_timeout_seconds
            )
        except asyncio.TimeoutError as exc:
            await self._withdraw(waiter)
            raise SchedulerQueueTimeout("Timed out waiting for an ASR execution slot") from exc
        except BaseException:
            await self._withdraw(waiter)
            raise

    async def _withdraw(self, waiter: asyncio.Future[bool]) -> None:
        async with self._lock:
            try:
                self._waiters.remove(waiter)
            except ValueError:
                # A release may have granted the slot just as this waiter timed out
                # or was cancelled. Return that granted slot to the next waiter.
                if waiter.done() and not waiter.cancelled() and waiter.result():
                    self._release_locked()

    def _release_locked(self) -> None:
        while self._waiters:
            waiter = self._waiters.popleft()
            if waiter.done():
                continue
            waiter.set_result(True)
            return
        if self._active <= 0:
            raise RuntimeError("ASR scheduler release without a matching acquire")
        self._active -= 1

    async def release(self) -> None:
        async with self._lock:
            self._release_locked()

    @asynccontextmanager
    async def slot(self) -> AsyncIterator[None]:
        acquire_task = asyncio.create_task(self.acquire())
        try:
            await asyncio.shield(acquire_task)
        except asyncio.CancelledError:
            acquire_task.cancel()
            try:
                await acquire_task
            except (asyncio.CancelledError, SchedulerError):
                pass
            else:
                await self.release()
            raise

        try:
            yield
        finally:
            release_task = asyncio.create_task(self.release())
            try:
                await asyncio.shield(release_task)
            except asyncio.CancelledError:
                await release_task
                raise

    async def snapshot(self) -> dict[str, int]:
        async with self._lock:
            return {
                "active": self._active,
                "queued": sum(not waiter.done() for waiter in self._waiters),
                "max_concurrency": self.max_concurrency,
                "max_queue": self.max_queue,
            }
