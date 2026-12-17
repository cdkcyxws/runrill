import asyncio
from secrets import token_hex
from uuid import uuid4

import pytest
from redis.asyncio import Redis
from redis.exceptions import NoPermissionError

from runrill import Runrill, Status, TaskContext, Worker


async def test_shutdown_handoff(app):
    started = asyncio.Event()

    @app.task()
    async def wait(ctx: TaskContext):
        if ctx.attempt == 1:
            started.set()
            await asyncio.Event().wait()
        return ctx.attempt

    job = await wait.enqueue()
    first = Worker(app, lease=0.4, shutdown_timeout=0.1)
    runner = asyncio.create_task(first.run())
    await asyncio.wait_for(started.wait(), 5)
    first.stop()
    await asyncio.wait_for(runner, 3)
    db = await app._db()
    stream = app._keys(job.id)[0]
    assert await job.status() == Status.RUNNING
    assert (await db.xpending(stream, "workers"))["pending"] == 1
    second = Worker(app, lease=0.4)
    runner = asyncio.create_task(second.run())
    try:
        assert await job.result(timeout=5) == 2
    finally:
        second.stop()
        await runner
    assert all(
        c["name"] != second._owner.encode() for c in await db.xinfo_consumers(stream, "workers")
    )


async def test_acl_scope_and_logs(caplog):
    url = "redis://127.0.0.1:16379"
    ns = uuid4().hex
    user = "test_" + ns
    secret = token_hex(18)
    opts = {"username": user, "password": secret}
    commands = [
        "ping",
        "eval",
        "time",
        "type",
        "get",
        "set",
        "exists",
        "hget",
        "hset",
        "hmget",
        "hdel",
        "hincrby",
        "xgroup|create",
        "xgroup|delconsumer",
        "xreadgroup",
        "xack",
        "xadd",
        "xdel",
        "xlen",
        "xpending",
        "xrange",
        "zadd",
        "zcard",
        "zrangebyscore",
        "zrevrangebyscore",
        "zrem",
        "rpush",
        "ltrim",
        "lrange",
        "pexpire",
    ]
    caplog.set_level("INFO", logger="runrill")
    async with Redis.from_url(url, protocol=2) as admin:
        assert await admin.execute_command(
            "ACL",
            "SETUSER",
            user,
            "reset",
            "on",
            ">" + secret,
            "~rr:{" + ns + "|default|*}:*",
            *("+" + c for c in commands),
        )
        try:
            with pytest.raises(NoPermissionError):
                async with Runrill(url, namespace="other", redis_options=opts):
                    pytest.fail("应拒绝越权访问")
            async with Runrill(url, namespace=ns, redis_options=opts) as app:

                @app.task()
                async def hidden(ctx: TaskContext, value):
                    await ctx.update_progress(50, "private-progress")
                    return value + "-private-result"

                worker = Worker(app)
                runner = asyncio.create_task(worker.run())
                try:
                    job = await hidden.enqueue("private-payload")
                    assert await job.result(timeout=5) == "private-payload-private-result"
                    assert (await job.history())[0]["attempt"] == 1
                finally:
                    worker.stop()
                    await runner
                stream = app._keys(job.id)[0]
                assert not await admin.xinfo_consumers(stream, "workers")
                assert job.id in caplog.text
                assert "private-" not in caplog.text and secret not in caplog.text
        finally:
            await admin.acl_deluser(user)
