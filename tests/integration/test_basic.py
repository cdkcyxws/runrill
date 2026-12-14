import asyncio

import pytest

from runrill import ConfigurationError, JobFailed, JobNotFound, Runrill, Status, TaskContext, Worker


async def test_roundtrip(app):
    @app.task()
    async def echo(ctx: TaskContext, value, *, delay, idempotency_key):
        return [ctx.job_id, ctx.attempt, value, delay, idempotency_key]

    @app.task()
    async def fail():
        raise RuntimeError("secret-value")

    job = await echo.enqueue(42, delay="later", idempotency_key="value")
    assert await job.status() == Status.QUEUED
    with pytest.raises(TimeoutError):
        await job.result(timeout=0.02)
    worker = Worker(app, concurrency=2)
    runner = asyncio.create_task(worker.run())
    try:
        other = app.get_job(job.id)
        assert await other.result(timeout=5) == [job.id, 1, 42, "later", "value"]
        assert await job.status() == Status.SUCCEEDED
        failed = await fail.enqueue()
        with pytest.raises(JobFailed, match="handler_error"):
            await failed.result(timeout=5)
        db = await app._db()
        ready, key, *_ = app._keys(failed.id)
        assert b"secret-value" not in b" ".join(await db.hvals(key))
        assert (await db.xpending(ready, "workers"))["pending"] == 0
        assert await db.xlen(ready) == 0
    finally:
        worker.stop()
        await asyncio.wait_for(runner, 5)


async def test_schema_guard(app, mode):
    async with Runrill(namespace=app.route.namespace, **mode) as peer:
        with pytest.raises(JobNotFound):
            await peer.get_job(peer.route.new_id()).status()
    with pytest.raises(ConfigurationError):
        await Runrill(namespace=app.route.namespace, partitions=2, **mode).start()
