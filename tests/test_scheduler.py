import asyncio

import pytest

from doubaoime_asr.scheduler import (
    SchedulerQueueFull,
    SchedulerQueueTimeout,
    TaskScheduler,
)


async def wait_for_queued(scheduler, expected):
    for _ in range(100):
        if (await scheduler.snapshot())["queued"] == expected:
            return
        await asyncio.sleep(0)
    raise AssertionError(f"scheduler did not reach queued={expected}")


@pytest.mark.asyncio
async def test_scheduler_grants_waiters_in_fifo_order():
    scheduler = TaskScheduler(max_concurrency=1, max_queue=3, queue_timeout_seconds=1)
    await scheduler.acquire()
    order = []

    async def waiter(name):
        await scheduler.acquire()
        order.append(name)
        await scheduler.release()

    tasks = [asyncio.create_task(waiter(name)) for name in ("first", "second", "third")]
    await wait_for_queued(scheduler, 3)
    await scheduler.release()
    await asyncio.gather(*tasks)

    assert order == ["first", "second", "third"]
    assert await scheduler.snapshot() == {
        "active": 0, "queued": 0, "max_concurrency": 1, "max_queue": 3
    }


@pytest.mark.asyncio
async def test_scheduler_rejects_when_waiting_queue_is_full():
    scheduler = TaskScheduler(max_concurrency=1, max_queue=1, queue_timeout_seconds=1)
    await scheduler.acquire()
    first = asyncio.create_task(scheduler.acquire())
    await wait_for_queued(scheduler, 1)

    with pytest.raises(SchedulerQueueFull):
        await scheduler.acquire()

    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    await scheduler.release()
    assert (await scheduler.snapshot())["active"] == 0
    assert (await scheduler.snapshot())["queued"] == 0


@pytest.mark.asyncio
async def test_scheduler_times_out_and_removes_waiter():
    scheduler = TaskScheduler(max_concurrency=1, max_queue=1, queue_timeout_seconds=0.01)
    await scheduler.acquire()

    with pytest.raises(SchedulerQueueTimeout):
        await scheduler.acquire()

    snapshot = await scheduler.snapshot()
    assert snapshot["active"] == 1
    assert snapshot["queued"] == 0
    await scheduler.release()


@pytest.mark.asyncio
async def test_scheduler_releases_slot_after_exception():
    scheduler = TaskScheduler(max_concurrency=1, max_queue=0)

    with pytest.raises(RuntimeError, match="task failed"):
        async with scheduler.slot():
            assert (await scheduler.snapshot())["active"] == 1
            raise RuntimeError("task failed")

    assert (await scheduler.snapshot())["active"] == 0


@pytest.mark.asyncio
async def test_scheduler_enforces_concurrency_limit():
    scheduler = TaskScheduler(max_concurrency=2, max_queue=2, queue_timeout_seconds=1)
    entered = 0
    maximum = 0
    lock = asyncio.Lock()
    release = asyncio.Event()
    both_entered = asyncio.Event()

    async def job():
        nonlocal entered, maximum
        async with scheduler.slot():
            async with lock:
                entered += 1
                maximum = max(maximum, entered)
                if entered == 2:
                    both_entered.set()
            await release.wait()
            async with lock:
                entered -= 1

    tasks = [asyncio.create_task(job()) for _ in range(3)]
    await wait_for_queued(scheduler, 1)
    assert (await scheduler.snapshot())["active"] == 2
    await asyncio.wait_for(both_entered.wait(), timeout=1)
    release.set()
    await asyncio.gather(*tasks)
    assert maximum == 2
    assert (await scheduler.snapshot())["active"] == 0


@pytest.mark.asyncio
async def test_scheduler_cancellation_after_grant_returns_slot_to_next_waiter():
    scheduler = TaskScheduler(max_concurrency=1, max_queue=2, queue_timeout_seconds=1)
    await scheduler.acquire()
    first_started = asyncio.Event()
    second_started = asyncio.Event()

    async def first_job():
        async with scheduler.slot():
            first_started.set()
            await asyncio.Event().wait()

    async def second_job():
        async with scheduler.slot():
            second_started.set()

    first = asyncio.create_task(first_job())
    await wait_for_queued(scheduler, 1)
    second = asyncio.create_task(second_job())
    await wait_for_queued(scheduler, 2)
    await scheduler.release()
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first

    await asyncio.wait_for(second_started.wait(), timeout=1)
    await second
    assert not first_started.is_set()
    assert (await scheduler.snapshot())["active"] == 0
