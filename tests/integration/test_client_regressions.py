from __future__ import annotations

import asyncio
from secrets import token_hex
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from redis.exceptions import AuthenticationError, RedisClusterException, ResponseError

from runrill import Runrill, Status, TaskContext, Worker
from runrill._connection import is_redis_access_error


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


async def test_worker_propagates_script_acl_error():
    url = "redis://127.0.0.1:16379"
    namespace = uuid4().hex
    user = f"test_{namespace}"
    password = token_hex(18)
    async with Redis.from_url(url, protocol=2) as admin:
        assert await admin.execute_command(
            "ACL",
            "SETUSER",
            user,
            "reset",
            "on",
            ">" + password,
            "~rr:{" + namespace + "|default|*}:*",
            "+ping",
            "+eval",
            "+get",
            "+set",
            "+xgroup|create",
        )
        try:
            async with Runrill(
                url, namespace=namespace, redis_options={"username": user, "password": password}
            ) as app:
                db = await app._db()
                with pytest.raises(ResponseError) as ordinary:
                    await db.eval("return redis.error_reply('ERR ordinary script failure')", 0)
                assert not is_redis_access_error(ordinary.value)
                # 启动已成功，首次维护先在 Lua 内检查没有授权的 XPENDING。
                async with asyncio.timeout(2):
                    with pytest.raises(ResponseError, match=r"^ACL failure in script:.*'xpending'"):
                        await Worker(app).run()
        finally:
            await admin.acl_deluser(user)
