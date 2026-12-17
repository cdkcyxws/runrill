from __future__ import annotations

import asyncio
from uuid import uuid4

import pytest
from redis.exceptions import AuthenticationError, RedisClusterException

from runrill import Runrill, Status, TaskContext, Worker


async def test_quoted_context_and_wait_timeout(app):
    @app.task()
    async def example(ctx: "TaskContext", value: int) -> list[str | int]:  # noqa: UP037
        return [ctx.job_id, value]

    job = await example.enqueue(42)
    with pytest.raises(TimeoutError):
        await job.result(timeout=0.02)
    assert await job.status() == Status.QUEUED
    worker = Worker(app)
    running = asyncio.create_task(worker.run())
    try:
        assert await job.result(timeout=5) == [job.id, 42]
    finally:
        worker.stop()
        await asyncio.wait_for(running, 5)


async def test_wait_bad_credentials(app, mode):
    @app.task()
    async def example():
        pass

    job = await example.enqueue()
    credentials = {"username": f"missing_{uuid4().hex}", "password": "test-only"}
    options = ["redis_options"]
    if "sentinels" in mode:
        options.append("sentinel_options")
    for option in options:
        reader = Runrill(namespace=app.route.namespace, **mode, **{option: credentials})
        try:
            handle = reader.get_job(job.id)
            error = (
                (AuthenticationError, RedisClusterException)
                if "cluster" in mode
                else AuthenticationError
            )
            async with asyncio.timeout(2):
                with pytest.raises(error):
                    await handle.result()
                with pytest.raises(error):
                    await anext(handle.watch())
        finally:
            await reader.aclose()
