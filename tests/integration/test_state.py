import asyncio
from uuid import uuid4

import pytest
from redis.exceptions import ResponseError

from runrill import (
    EnqueueOptions,
    IdempotencyConflict,
    JobFailed,
    QueueFull,
    Runrill,
    Status,
    Worker,
    _scripts,
)


async def test_idempotency_and_redrive(app):
    count = 0

    @app.task()
    async def fragile(n):
        nonlocal count
        count += 1
        if count == 1:
            raise ValueError
        return n

    opts = EnqueueOptions("key")
    jobs = await asyncio.gather(*(app.enqueue("fragile", [1], options=opts) for _ in range(16)))
    assert len({j.id for j in jobs}) == 1
    job = jobs[0]
    with pytest.raises(IdempotencyConflict):
        await app.enqueue("fragile", [2], options=opts)
    worker = Worker(app)
    runner = asyncio.create_task(worker.run())
    try:
        with pytest.raises(JobFailed):
            await job.result(timeout=5)
        assert (await job.history())[0]["reason"] == "handler_error"
        assert await app.dead_letters(app.route.parse(job.id)) == [job]
        with pytest.raises(IdempotencyConflict):
            await app.redrive(job.id, idempotency_key="key")
        second = await app.redrive(job.id, idempotency_key="new")
        assert await second.parent_id() == job.id
        assert await second.result(timeout=5) == 1
        assert await app.redrive(job.id, idempotency_key="new") == second
        assert await job.status() == Status.FAILED
    finally:
        worker.stop()
        await runner


async def test_fence_and_recovery_limit(app):
    @app.task()
    async def noop():
        pass

    db = await app._db()
    job = await noop.enqueue()
    keys = app._keys(job.id)
    n = len(keys)
    for attempt in range(1, 5):
        rows = await db.xreadgroup("workers", "old", {keys[0]: ">"}, count=1)
        mid, fields = rows[0][1][0]
        claim = [job.id, mid, fields[b"gen"], "old", uuid4().hex]
        _, _, fence, number = await db.eval(_scripts.CLAIM, n, *keys, *claim, 100, app._ttl)
        assert fence == number == attempt
        proof = [*claim, fence]
        for i in range(1, 6):
            bad = proof.copy()
            bad[i] = "wrong"
            assert not await db.eval(_scripts.FINISH, n, *keys, *bad, "succeeded", "99", 5000)
        await asyncio.sleep(0.13)
        assert not await db.eval(_scripts.HEARTBEAT, n, *keys, *proof, 1000)
        assert not await db.eval(_scripts.FINISH, n, *keys, *proof, "succeeded", "99", 5000)
        assert await db.eval(_scripts.RECOVER, n, *keys, job.id, 5000)
        assert not await db.eval(_scripts.FINISH, n, *keys, *proof, "succeeded", "99", 5000)
    assert await job.status() == Status.FAILED
    assert [item["reason"] for item in await job.history()] == ["lease_expired"] * 4
    assert await db.xlen(keys[0]) == 0


async def test_wrongtype_and_limits(mode):
    with pytest.raises(ValueError):
        Runrill(retention=10**30)
    async with Runrill(namespace=uuid4().hex, partitions=1, max_pending=1, **mode) as app:

        @app.task()
        async def noop():
            return None

        db = await app._db()
        prefix = app.route.prefix(0)
        await db.set(prefix + "leases", "wrong")
        with pytest.raises(ResponseError, match="WRONGTYPE"):
            await noop.enqueue()
        assert await db.xlen(prefix + "ready") == 0
        await db.delete(prefix + "leases")
        await db.zadd(prefix + "leases", {b"invalid": 1, b"\\xff": 1})
        job = await noop.enqueue()
        with pytest.raises(QueueFull):
            await noop.enqueue()
        worker = Worker(app)
        runner = asyncio.create_task(worker.run())
        try:
            assert await job.result(timeout=3) is None
            assert not await db.zcard(prefix + "leases")
        finally:
            worker.stop()
            await runner


@pytest.mark.parametrize("phase", ["queued", "expired"])
async def test_invalid_index_does_not_block_queue(mode, phase):
    async with Runrill(namespace=uuid4().hex, partitions=1, **mode) as app:

        @app.task()
        async def ok():
            return 42

        db = await app._db()
        bad = await app.enqueue("ok", options=EnqueueOptions("first"))
        keys = await app._transition_keys(bad.id)
        good = await app.enqueue("ok", options=EnqueueOptions("second"))
        if phase == "expired":
            rows = await db.xreadgroup("workers", "old", {keys[0]: ">"}, count=1)
            mid, fields = rows[0][1][0]
            await db.eval(
                _scripts.CLAIM,
                len(keys),
                *keys,
                bad.id,
                mid,
                fields[b"gen"],
                "old",
                "token",
                100,
                app._ttl,
            )
            await asyncio.sleep(0.13)
        await db.hset(keys[1], "idem", keys[6][:-64].encode() + b"\xff" * 64)
        other = await app.enqueue("ok", options=EnqueueOptions("third"))
        valid = (await app._transition_keys(good.id))[6]
        await db.hset(app._keys(other.id)[1], "idem", valid)
        worker = Worker(app, concurrency=1, lease=0.3)
        runner = asyncio.create_task(worker.run())
        try:
            for job in (bad, other):
                with pytest.raises(JobFailed, match="invalid_index"):
                    await job.result(timeout=5)
            assert await good.result(timeout=5) == 42
            assert await app.enqueue("ok", options=EnqueueOptions("second")) == good
            assert not runner.done()
        finally:
            worker.stop()
            await runner
