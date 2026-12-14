"""从真实 Redis 的任务状态、索引和执行历史核对控制操作。"""

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta, timezone
from uuid import uuid4

import pytest

from runrill import (
    EnqueueOptions,
    IdempotencyConflict,
    JobCancelled,
    JobFailed,
    JobNotFound,
    Runrill,
    Status,
    TaskContext,
    Worker,
)


@asynccontextmanager
async def _running(app):
    worker = Worker(app, lease=0.6, poll_interval=0.03)
    runner = asyncio.create_task(worker.run())
    try:
        yield
    finally:
        worker.stop()
        await asyncio.wait_for(runner, 10)


async def _cancelled(job):
    with pytest.raises(JobCancelled):
        await job.result(timeout=5)
    assert await job.status() == Status.CANCELLED
    assert not await job.cancel()


async def test_scheduling_uses_redis_clock_and_deduplicates(app):
    @app.task()
    async def echo(value):
        return value

    db = await app._db()
    # 指定同槽键，让各拓扑统一使用 Redis 时间，不依赖测试机的墙钟。
    sec, usec = await db.eval("return redis.call('TIME')", 1, app.route.prefix(0) + "ready")
    target = int(sec) * 1000 + int(usec) // 1000 + 600
    absolute = datetime.fromtimestamp(target / 1000, UTC)
    later = EnqueueOptions("relative", delay=0.4)
    at = EnqueueOptions("absolute", run_at=absolute)
    one = await app.enqueue("echo", [1], options=later)
    two = await app.enqueue("echo", [2], options=at)
    created = int(await db.hget(app._keys(one.id)[1], "created"))
    deadlines = [(one, created + 400), (two, target)]
    for job, due in deadlines:
        assert await job.status() == Status.SCHEDULED
        assert await db.zscore(app._keys(job.id)[3], job.id) == due

    local = absolute.astimezone(timezone(timedelta(hours=8)))
    assert await app.enqueue("echo", [2], options=EnqueueOptions("absolute", run_at=local)) == two
    assert await app.enqueue("echo", [1], options=later) == one
    assert await app.enqueue("echo", [2], options=at) == two
    with pytest.raises(IdempotencyConflict):
        await app.enqueue("echo", [1], options=EnqueueOptions("relative", delay=1))
    with pytest.raises(IdempotencyConflict):
        await app.enqueue("echo", [2], options=EnqueueOptions("absolute"))

    async with _running(app), _running(app):
        assert await one.result(timeout=5) == 1
        assert await two.result(timeout=5) == 2
        for job, due in deadlines:
            history = await job.history()
            assert len(history) == 1
            assert history[0]["started"] >= due
            assert await db.zscore(app._keys(job.id)[3], job.id) is None
        assert await app.enqueue("echo", [2], options=at) == two


async def test_invalid_schedule_is_rejected_before_write(app):
    @app.task()
    async def noop():
        pass

    for options in (
        {"delay": -1},
        {"delay": float("inf")},
        {"delay": float("nan")},
        {"delay": True},
        {"delay": 1, "run_at": datetime.now(UTC)},
        {"run_at": datetime(2030, 1, 1)},
    ):
        with pytest.raises(ValueError):
            await app.enqueue("noop", options=EnqueueOptions(**options))
    db = await app._db()
    for partition in range(app.route.partitions):
        prefix = app.route.prefix(partition)
        assert await db.xlen(prefix + "ready") == await db.zcard(prefix + "scheduled") == 0


async def test_already_due_goes_straight_to_stream(app):
    @app.task()
    async def echo():
        return "ready"

    instant = await app.enqueue("echo", options=EnqueueOptions(delay=0))
    past = await app.enqueue(
        "echo", options=EnqueueOptions(run_at=datetime(2000, 1, 1, tzinfo=UTC))
    )
    assert await instant.status() == await past.status() == Status.QUEUED
    async with _running(app):
        assert await instant.result(timeout=5) == await past.result(timeout=5) == "ready"


async def test_retry_backoff_and_timeout_budget(app):
    @app.task(max_retries=2, retry_delay=0.2)
    async def flaky(ctx: TaskContext):
        if ctx.attempt < 3:
            raise RuntimeError
        return ctx.attempt

    @app.task(timeout=0.15, max_retries=1, retry_delay=0.1)
    async def stalled():
        await asyncio.Event().wait()

    @app.task(timeout=2)
    async def raises_timeout():
        raise TimeoutError("downstream")

    @app.task(timeout=0.1)
    async def suppresses_cancel():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            return "late"

    raised = await raises_timeout.enqueue()
    suppressed = await suppresses_cancel.enqueue()
    job = await flaky.enqueue()
    timed = await stalled.enqueue()
    async with _running(app):
        with pytest.raises(JobFailed, match="timeout"):
            await timed.result(timeout=5)
        with pytest.raises(JobFailed, match="handler_error"):
            await raised.result(timeout=5)
        with pytest.raises(JobFailed, match="timeout"):
            await suppressed.result(timeout=5)
        assert await job.result(timeout=5) == 3
    history = await job.history()
    assert [row["attempt"] for row in history] == [1, 2, 3]
    assert [row["reason"] for row in history] == ["handler_error", "handler_error", "succeeded"]
    assert history[1]["started"] - history[0]["finished"] >= 200
    assert history[2]["started"] - history[1]["finished"] >= 400
    assert [row["reason"] for row in await timed.history()] == ["timeout", "timeout"]
    assert await timed.status() == Status.FAILED
    assert timed in await app.dead_letters(app.route.parse(timed.id))
    assert not await timed.cancel()
    assert not await job.cancel()


async def test_cancel_pending_and_retry_wait(app):
    calls = []

    @app.task(max_retries=2, retry_delay=60)
    async def fail(ctx: TaskContext):
        calls.append(ctx.job_id)
        raise RuntimeError

    opts = EnqueueOptions("wait", delay=60)
    queued = await fail.enqueue()
    later = await app.enqueue("fail", options=opts)
    for job in (queued, later):
        assert await job.cancel()
        await _cancelled(job)
        assert await job.history() == []
    assert await app.enqueue("fail", options=opts) == later

    retry = await fail.enqueue()
    async with _running(app):
        async with asyncio.timeout(5):
            while await retry.status() != Status.RETRY_WAIT:  # noqa: ASYNC110 - 轮询独立进程可见状态
                await asyncio.sleep(0.02)
        assert await retry.cancel()
        await _cancelled(retry)
        assert [row["reason"] for row in await retry.history()] == ["handler_error"]
    assert calls == [retry.id]
    db = await app._db()
    for job in (queued, later, retry):
        ready, _, leases, scheduled, dlq, *_ = app._keys(job.id)
        assert await db.xlen(ready) == (await db.xpending(ready, "workers"))["pending"] == 0
        for index in (scheduled, leases, dlq):
            assert await db.zscore(index, job.id) is None


async def test_running_cancel_signal_and_late_success(app):
    started = asyncio.Event()
    observed = []

    @app.task(max_retries=2)
    async def cooperative(ctx: TaskContext):
        started.set()
        try:
            while not ctx.cancelled:  # noqa: ASYNC110 - 业务协作取消标志
                await asyncio.sleep(0.02)
        except asyncio.CancelledError:
            pass
        observed.append(ctx.cancelled)
        return "late"

    job = await cooperative.enqueue()
    async with _running(app):
        await asyncio.wait_for(started.wait(), 5)
        assert await job.cancel()
        await _cancelled(job)
    assert observed == [True]
    assert [row["reason"] for row in await job.history()] == ["cancelled"]


async def test_cancel_races_completion(app):
    started = asyncio.Event()
    finish = asyncio.Event()

    @app.task()
    async def race():
        started.set()
        await finish.wait()
        return 42

    job = await race.enqueue()
    async with _running(app):
        await asyncio.wait_for(started.wait(), 5)
        finish.set()
        if await job.cancel():
            await _cancelled(job)
            outcome = "cancelled"
        else:
            assert await job.result(timeout=5) == 42
            outcome = "succeeded"
        assert [row["reason"] for row in await job.history()] == [outcome]


async def test_retention_starts_at_terminal_state(mode):
    async with Runrill(namespace=uuid4().hex, retention=0.5, **mode) as app:

        @app.task()
        async def echo(value):
            return value

        opts = EnqueueOptions("retained")
        job = await app.enqueue("echo", [1], options=opts)
        keys = await app._transition_keys(job.id)
        db = await app._db()
        for key in (keys[1], keys[6]):
            assert await db.pttl(key) == -1
        async with _running(app):
            assert await job.result(timeout=5) == 1
            assert await app.enqueue("echo", [1], options=opts) == job
            for key in (keys[1], keys[5], keys[6]):
                assert 0 <= await db.pttl(key) <= 500
            await asyncio.sleep(0.6)
            for read in (job.status, job.result, job.history, job.cancel):
                with pytest.raises(JobNotFound):
                    await read()
            assert not await db.exists(keys[1], keys[5], keys[6])
            reused = await app.enqueue("echo", [2], options=opts)
            assert reused.id != job.id
            assert await reused.result(timeout=5) == 2
