import asyncio
from uuid import uuid4

import pytest
from redis.asyncio import Redis

from runrill import JobNotFound, LeaseLost, Runrill, TaskContext, Worker


async def test_history_tail_and_fencing(app):
    contexts = []

    @app.task(max_retries=1, retry_delay=0.05)
    async def report(ctx: TaskContext):
        contexts.append(ctx)
        if ctx.attempt == 1:
            await ctx.update_progress(1, "读取")
            raise RuntimeError
        with pytest.raises(LeaseLost):
            await contexts[0].update_progress(99)
        for percent in (0, 20, 100):
            await ctx.update_progress(percent, "生成", stage="输出")
        return True

    job = await report.enqueue()
    worker = Worker(app)
    runner = asyncio.create_task(worker.run())
    try:
        async with asyncio.timeout(8):
            updates = [item async for item in job.watch()]
        assert await job.result(timeout=1)
        assert [(x.revision, x.attempt, x.percent) for x in updates] == [
            (1, 1, 1),
            (2, 2, 0),
            (3, 2, 20),
            (4, 2, 100),
        ]
        assert [item async for item in job.watch(after=2)] == updates[2:]
        assert await job.progress() == updates[-1]
        assert updates[-1].stage == "输出"
        with pytest.raises(LeaseLost):
            await contexts[-1].update_progress(0)
    finally:
        worker.stop()
        await runner


async def test_trim_and_expire(mode):
    async with Runrill(namespace=uuid4().hex, retention=0.6, **mode) as app:

        @app.task()
        async def run(ctx: TaskContext):
            for invalid in [-1, 101, float("inf"), True]:
                with pytest.raises(ValueError):
                    await ctx.update_progress(invalid)
            with pytest.raises(ValueError):
                await ctx.update_progress(10, "x" * 257)
            for i in range(105):
                await ctx.update_progress(min(100, i))

        worker = Worker(app)
        runner = asyncio.create_task(worker.run())
        try:
            job = await run.enqueue()
            await job.result(timeout=10)
            db = await app._db()
            assert await db.xlen(app._keys(job.id)[7]) == 100
            assert [x.revision async for x in job.watch(after=1)] == [105]
            await asyncio.sleep(0.7)
            with pytest.raises(JobNotFound):
                await job.status()
            assert not await db.exists(app._keys(job.id)[7])
        finally:
            worker.stop()
            await runner


async def test_watch_redis_disconnect():
    url = "redis://127.0.0.1:16379"
    ns = uuid4().hex
    async with (
        Redis.from_url(url, protocol=2, single_connection_client=True) as subscriber,
        Runrill(url, namespace=ns) as app,
        Runrill(client=subscriber, namespace=ns) as reader,
    ):
        resume = asyncio.Event()

        @app.task()
        async def report(ctx: TaskContext):
            await ctx.update_progress(25)
            await resume.wait()
            await ctx.update_progress(100)

        job = await report.enqueue()
        worker = Worker(app)
        runner = asyncio.create_task(worker.run())
        try:
            async with asyncio.timeout(10):
                stream = reader.get_job(job.id).watch()
                assert (await anext(stream)).percent == 25
                old_id = await subscriber.client_id()
                db = await app._db()
                assert await db.client_kill_filter(_id=old_id) == 1
                resume.set()
                assert [x.percent async for x in stream] == [100]
                assert await subscriber.client_id() != old_id
                assert await job.result(timeout=1) is None
        finally:
            resume.set()
            worker.stop()
            await runner
