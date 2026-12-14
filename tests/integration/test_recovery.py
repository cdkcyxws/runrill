"""在真实进程退出和 Redis 消费组所有权变化时验证恢复行为。"""

import asyncio
import json
import os
import sys
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest

from runrill import JobFailed, Runrill, Status, TaskContext, Worker

LEASE = 0.6
GROUP = "workers"


def _worker(app):
    return Worker(app, lease=LEASE, poll_interval=0.03)


@asynccontextmanager
async def _running(app):
    worker = _worker(app)
    runner = asyncio.create_task(worker.run())
    try:
        yield
    finally:
        worker.stop()
        await asyncio.wait_for(runner, 10)


async def _victim(mode, namespace, job_id, point):
    """子进程只在到达确切故障点后通知父进程。"""
    async with Runrill(namespace=namespace, **mode) as app:
        if point == "read":
            db = await app._db()
            stream = app._keys(job_id)[0]
            rows = await db.xreadgroup(GROUP, "victim", {stream: ">"}, count=1)
            assert rows[0][1][0][1][b"id"] == job_id.encode()
            print("read", flush=True)
            await asyncio.Event().wait()

        @app.task()
        async def held(ctx: TaskContext):
            assert ctx.job_id == job_id
            print("running", flush=True)
            await asyncio.Event().wait()

        await _worker(app).run()


@pytest.mark.parametrize("point", ["read", "running"])
async def test_kill_and_recover(app, mode, point):
    @app.task()
    async def held(ctx: TaskContext):
        return ctx.attempt

    job = await held.enqueue()
    db = await app._db()
    ready, key, *_ = app._keys(job.id)
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        __file__,
        json.dumps(mode),
        app.route.namespace,
        job.id,
        point,
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        assert proc.stdout is not None
        line = await asyncio.wait_for(proc.stdout.readline(), 30)
        assert line.strip() == point.encode()
        assert (await db.xpending(ready, GROUP))["pending"] == 1
        assert await job.status() == (Status.QUEUED if point == "read" else Status.RUNNING)
        assert proc.returncode is None
    finally:
        if proc.returncode is None:
            proc.kill()
        await asyncio.wait_for(proc.wait(), 10)
    assert proc.returncode != 0

    # 已读但未领取不消耗 attempt，已启动的执行必须以新 attempt 恢复。
    expected = 1 if point == "read" else 2
    async with _running(app):
        assert await job.result(timeout=10) == expected
    assert await db.hmget(key, "gen", "attempt") == [str(expected).encode()] * 2
    assert (await db.xpending(ready, GROUP))["pending"] == 0
    assert await db.xlen(ready) == 0


async def test_active_lease_outlives_pending_transfer(app):
    started = asyncio.Event()
    release = asyncio.Event()
    attempts = []

    @app.task()
    async def long_task(ctx: TaskContext):
        attempts.append(ctx.attempt)
        started.set()
        await release.wait()
        return ctx.attempt

    db = await app._db()
    job = await long_task.enqueue()
    ready, key, *_ = app._keys(job.id)
    async with _running(app):
        await asyncio.wait_for(started.wait(), 5)
        try:
            mid, expiry = await db.hmget(key, "mid", "until")
            # 强制 PEL 条目空闲并转移，业务租约依然属于原执行者。
            assert await db.xclaim(ready, GROUP, "moved", 0, [mid], idle=10000, justid=True) == [
                mid
            ]
            async with _running(app):
                await asyncio.sleep(LEASE * 2.5)
                assert await job.status() == Status.RUNNING
                assert int(await db.hget(key, "until")) > int(expiry)
                pending = await db.xpending_range(ready, GROUP, "-", "+", 10)
                assert [row["message_id"] for row in pending] == [mid]
                assert await db.xlen(ready) == 1
                release.set()
                assert await job.result(timeout=5) == 1
        finally:
            release.set()
    assert attempts == [1]
    assert (await db.xpending(ready, GROUP))["pending"] == 0


async def test_duplicate_wrong_partition_and_poison(app):
    calls = []

    @app.task()
    async def once(ctx: TaskContext):
        calls.append(ctx.job_id)
        return "ok"

    job = await once.enqueue()
    db = await app._db()
    ready, key, *_ = app._keys(job.id)
    partition = app.route.parse(job.id)
    other = app.route.prefix((partition + 1) % app.route.partitions)
    mid, gen = await db.hmget(key, "mid", "gen")
    fields = {"id": job.id, "gen": gen}
    # 两个分区可以有同样的 Stream ID。伪造消息不能确认另一个槽的真实消息。
    forged = await db.xadd(other + "ready", fields, id=mid)
    await db.xadd(ready, fields)
    await db.xadd(ready, {"id": job.id, "gen": 0})
    missing = await db.xadd(ready, {"untrusted": "redact-me"})
    malformed = await db.xadd(ready, {"id": b"\xff", "gen": 1})
    await db.xadd(ready, {"id": job.id, "gen": "bad"})
    orphan = f"{app.route.queue}.{partition}.{uuid4().hex}"
    await db.xadd(ready, {"id": orphan, "gen": 1})

    broken = await once.enqueue()
    broken_keys = app._keys(broken.id)
    await db.hset(broken_keys[1], "body", b"\xff")
    async with _running(app):
        assert await job.result(timeout=10) == "ok"
        with pytest.raises(JobFailed, match="invalid_payload"):
            await broken.result(timeout=10)
        # 在终态后再次注入旧消息，并等到所有相关分区的积压归零。
        await db.xadd(ready, fields)
        for stream in {ready, other + "ready", broken_keys[0]}:
            async with asyncio.timeout(5):
                while await db.xlen(stream):  # noqa: ASYNC110 - 观察真实 Redis 队列
                    await asyncio.sleep(0.05)
            assert (await db.xpending(stream, GROUP))["pending"] == 0

    assert calls == [job.id]
    assert await job.status() == Status.SUCCEEDED
    assert await db.zscore(broken_keys[4], broken.id) is not None
    for prefix, expected in [
        (app.route.prefix(partition), {missing, malformed}),
        (other, {forged}),
    ]:
        records = await db.xrange(prefix + "invalid")
        assert expected <= {data[b"mid"] for _, data in records}
        for _, data in records:
            assert data == {b"mid": data[b"mid"], b"reason": b"bad_message"}


if __name__ == "__main__" and os.getenv("RUNRILL_LAB") == "1":
    asyncio.run(_victim(json.loads(sys.argv[1]), *sys.argv[2:]))
