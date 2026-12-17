import asyncio
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from runrill import EnqueueOptions, Runrill, Status, TaskContext, Worker
from runrill import _scripts as scripts

GROUP = "workers"


@asynccontextmanager
async def running(worker):
    runner = asyncio.create_task(worker.run())
    try:
        yield runner
    finally:
        worker.stop()
        await asyncio.wait_for(runner, 8)


def key_at(app, p, token):
    for i in range(10_000):
        key = f"rotation-{token}-{i}"
        if app.route.parse(app.route.new_id(key)) == p:
            return key
    raise AssertionError("未找到目标分区")


@pytest.mark.parametrize("point", ["maintenance", "read", "before_claim"])
async def test_stop_hands_off_unclaimed_messages(app, monkeypatch, point):
    @app.task()
    async def once(ctx: TaskContext):
        return ctx.attempt

    job = await once.enqueue()
    first = Worker(app)
    db = await app._db()
    stream, key, *_ = app._keys(job.id)
    original_mid = await db.hget(key, "mid")
    entered = asyncio.Event()
    resume = asyncio.Event()
    maintain = first._maintain
    read = db.xreadgroup
    keys = app._transition_keys

    async def pause_maintenance():
        await maintain()
        entered.set()
        await resume.wait()

    async def pause_read(*args, **kwargs):
        assert point != "maintenance" or args[1] != first._owner
        rows = await read(*args, **kwargs)
        if point == "read" and args[1] == first._owner and rows:
            entered.set()
            await resume.wait()
        return rows

    async def pause_claim(job_id):
        result = await keys(job_id)
        if point == "before_claim" and not resume.is_set():
            entered.set()
            await resume.wait()
        return result

    monkeypatch.setattr(db, "xreadgroup", pause_read)
    if point == "maintenance":
        monkeypatch.setattr(first, "_maintain", pause_maintenance)
    if point == "before_claim":
        monkeypatch.setattr(app, "_transition_keys", pause_claim)

    async with running(first) as runner:
        try:
            await asyncio.wait_for(entered.wait(), 5)
            first.stop()
        finally:
            resume.set()
        await asyncio.wait_for(runner, 5)

    mid, gen, attempt = await db.hmget(key, "mid", "gen", "attempt")
    assert gen == b"1" and attempt == b"0"
    assert (mid == original_mid) == (point == "maintenance")
    assert await job.status() is Status.QUEUED
    assert await job.history() == []
    assert (await db.xpending(stream, GROUP))["pending"] == 0
    assert first._owner.encode() not in {c["name"] for c in await db.xinfo_consumers(stream, GROUP)}
    async with running(Worker(app)):
        assert await job.result(timeout=3) == 1


async def test_retirement_waits_for_lease_and_keeps_live_consumers(app):
    started = asyncio.Event()
    grace_elapsed = asyncio.Event()

    @app.task()
    async def held(ctx: TaskContext):
        if ctx.attempt == 1:
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                grace_elapsed.set()
        return ctx.attempt

    job = await held.enqueue()
    stream, key, *_ = app._keys(job.id)
    db = await app._db()
    first = Worker(app, lease=0.7, shutdown_timeout=0.06)
    async with running(first) as runner:
        await asyncio.wait_for(started.wait(), 5)
        first.stop()
        await asyncio.wait_for(grace_elapsed.wait(), 2)
        await asyncio.wait_for(runner, 5)
    assert await job.status() is Status.RUNNING
    assert (await db.xpending(stream, GROUP))["pending"] == 1
    owner = first._owner.encode()
    assert owner in {c["name"] for c in await db.xinfo_consumers(stream, GROUP)}

    p = app.route.parse(job.id)
    other = EnqueueOptions(key_at(app, p, "legacy"))
    legacy = await app.enqueue("held", options=other)
    assert await db.xreadgroup(GROUP, "legacy", {stream: ">"}, count=1)
    assert await legacy.cancel()

    async with running(Worker(app, lease=0.7, poll_interval=0.02)):
        assert await job.result(timeout=5) == 2
        async with asyncio.timeout(5):
            while True:
                consumers = {c["name"] for c in await db.xinfo_consumers(stream, GROUP)}
                if owner not in consumers:
                    break
                await asyncio.sleep(0.025)
        assert b"legacy" in consumers
        assert await db.hmget(key, "attempt", "gen") == [b"2", b"2"]


@pytest.mark.parametrize("race", ["cancel_first", "requeue_first", "lost_reply"])
async def test_stop_drains_buffered_messages_during_cancellation_and_retry(app, monkeypatch, race):
    @app.task()
    async def once(ctx: TaskContext):
        return ctx.attempt

    jobs = [await app.enqueue("once", options=EnqueueOptions(key_at(app, 0, i))) for i in range(9)]
    first_job = jobs[0]
    db = await app._db()
    stream = app.route.prefix(0) + "ready"
    first = Worker(app, concurrency=8)
    entered = asyncio.Event()
    resume = asyncio.Event()
    crossed = asyncio.Event()
    read = db.xreadgroup
    evaluate = db.eval

    async def pause_read(*args, **kwargs):
        rows = await read(*args, **kwargs)
        if args[1] == first._owner and rows:
            assert len(rows[0][1]) == 8
            entered.set()
            await resume.wait()
        return rows

    async def race_requeue(script, *args):
        result = await evaluate(script, *args)
        if script == scripts.REQUEUE and args[3] == first_job.id:
            if race == "requeue_first":
                assert await first_job.cancel()
            if race == "lost_reply":
                assert result == 1
                assert await evaluate(script, *args) == 0
                crossed.set()
                raise RedisConnectionError("测试已提交的回复丢失")
            crossed.set()
        return result

    monkeypatch.setattr(db, "xreadgroup", pause_read)
    monkeypatch.setattr(db, "eval", race_requeue)
    async with running(first):
        try:
            await asyncio.wait_for(entered.wait(), 5)
            first.stop()
            if race == "cancel_first":
                assert await first_job.cancel()
        finally:
            resume.set()
    assert crossed.is_set()
    assert (await db.xpending(stream, GROUP))["pending"] == 0
    assert await db.xlen(stream) == (9 if race == "lost_reply" else 8)
    assert await asyncio.gather(*(job.history() for job in jobs)) == [[]] * 9
    if race != "lost_reply":
        assert await first_job.status() is Status.CANCELLED
        jobs = jobs[1:]
    async with running(Worker(app)):
        assert await asyncio.gather(*(job.result(timeout=4) for job in jobs)) == [1] * len(jobs)


async def test_pending_handoff_precedes_active_shutdown_grace(app, monkeypatch):
    started = asyncio.Event()
    reading = asyncio.Event()
    resume_read = asyncio.Event()
    release = asyncio.Event()

    @app.task()
    async def held():
        started.set()
        await release.wait()

    @app.task()
    async def quick(ctx: TaskContext):
        return ctx.attempt

    job = await app.enqueue("held", options=EnqueueOptions(key_at(app, 0, "held")))
    db = await app._db()
    first = Worker(app, concurrency=8, shutdown_timeout=10)
    read = db.xreadgroup

    async def pause_read(*args, **kwargs):
        rows = await read(*args, **kwargs)
        if args[1] == first._owner and rows and started.is_set():
            assert len(rows[0][1]) > 1
            reading.set()
            await resume_read.wait()
        return rows

    monkeypatch.setattr(db, "xreadgroup", pause_read)
    async with running(first) as runner:
        try:
            await asyncio.wait_for(started.wait(), 5)
            queued = [
                await app.enqueue("quick", options=EnqueueOptions(key_at(app, 0, i), delay=0.1))
                for i in range(3)
            ]
            await asyncio.wait_for(reading.wait(), 5)
            first.stop()
            resume_read.set()
            async with running(Worker(app)):
                assert await asyncio.gather(*(j.result(timeout=3) for j in queued)) == [1, 1, 1]
                assert not runner.done()
                assert await job.status() is Status.RUNNING
        finally:
            resume_read.set()
            release.set()
        assert await job.result(timeout=3) is None


async def test_live_lease_does_not_displace_new_work(mode):
    async with Runrill(namespace=uuid4().hex, partitions=128, **mode) as app:
        entered = asyncio.Event()
        release = asyncio.Event()

        @app.task()
        async def held(ctx: TaskContext):
            entered.set()
            await release.wait()
            return ctx.attempt

        @app.task()
        async def quick():
            return "ok"

        db = await app._db()
        long_job = await app.enqueue("held", options=EnqueueOptions(key_at(app, 0, "held")))
        ready = app._keys(long_job.id)[0]
        first = Worker(app, lease=0.3, concurrency=1)
        async with running(first):
            try:
                await asyncio.wait_for(entered.wait(), 5)
                await asyncio.sleep(0.32)
                job = await app.enqueue("quick", options=EnqueueOptions(key_at(app, 127, "new")))
                async with running(Worker(app, lease=0.3)):
                    assert await job.result(timeout=2) == "ok"
                    assert await long_job.status() is Status.RUNNING
                    rows = await db.xpending_range(ready, GROUP, "-", "+", 1)
                    assert rows[0]["consumer"] == first._owner.encode()
                    assert rows[0]["times_delivered"] == 1
            finally:
                release.set()
            assert await long_job.result(timeout=5) == 1


async def test_maintenance_progresses_while_fresh_work_arrives(mode):
    async with Runrill(namespace=uuid4().hex, partitions=128, **mode) as app:
        entered = asyncio.Event()
        loading = asyncio.Event()
        fresh = []

        @app.task()
        async def held(ctx: TaskContext):
            if ctx.attempt == 1:
                entered.set()
                await asyncio.Event().wait()
            return ctx.attempt

        @app.task()
        async def quick():
            await asyncio.sleep(0.002)
            return "ok"

        recovery = await app.enqueue("held", options=EnqueueOptions(key_at(app, 127, "recover")))
        async with running(Worker(app, lease=0.35, shutdown_timeout=0.01)):
            await asyncio.wait_for(entered.wait(), 5)
        delayed = await app.enqueue(
            "quick", options=EnqueueOptions(key_at(app, 127, "delayed"), delay=0.1)
        )

        async def produce():
            for i in range(2048):
                fresh.append(await app.enqueue("quick", options=EnqueueOptions(key_at(app, 0, i))))
                loading.set()
                await asyncio.sleep(0.002)

        producer = asyncio.create_task(produce())
        try:
            await asyncio.wait_for(loading.wait(), 5)
            async with running(Worker(app, lease=0.35, concurrency=4)):
                assert await delayed.result(timeout=4) == "ok"
                assert await recovery.result(timeout=4) == 2
                assert not producer.done()
                assert await fresh[0].result(timeout=4) == "ok"
        finally:
            producer.cancel()
            result = await asyncio.gather(producer, return_exceptions=True)
            assert isinstance(result[0], asyncio.CancelledError)


async def test_due_page_skips_many_corrupt_records(mode, caplog):
    async with Runrill(namespace=uuid4().hex, partitions=2, **mode) as app:

        @app.task()
        async def task(n):
            return n

        db = await app._db()
        bad = []
        for i in range(40):
            job = await app.enqueue(
                "task", [i], options=EnqueueOptions(key_at(app, 0, i), delay=0.01)
            )
            _, key, *_, history, _, _ = app._keys(job.id)
            due = await db.hget(key, "due")
            if i % 2 == 0:
                await db.set(history, "private-record", ex=30)
            else:
                await db.hset(key, "due", "private-record")
            bad.append((job, key, history, due))
        good = [
            await app.enqueue(
                "task", [p], options=EnqueueOptions(key_at(app, p, "good"), delay=0.05)
            )
            for p in range(2)
        ]
        async with running(Worker(app, poll_interval=0.02)):
            assert [await job.result(timeout=5) for job in good] == [0, 1]
            assert await bad[0][0].status() is Status.SCHEDULED
            assert await db.get(bad[0][2]) == b"private-record"
            assert await db.hget(bad[1][1], "due") == b"private-record"
            assert "private-record" not in caplog.text
            assert "分区 0，操作 scheduled，原因 WRONGTYPE" in caplog.text
            for _, key, history, due in bad:
                await db.delete(history)
                await db.hset(key, "due", due)
            assert [await job.result(timeout=8) for job, *_ in bad] == list(range(40))
