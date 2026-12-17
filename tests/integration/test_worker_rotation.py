import asyncio
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest
from redis.exceptions import AuthenticationError, NoPermissionError, ResponseError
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


async def claim_for_test(app, job, lease=30_000):
    db = await app._db()
    keys = await app._transition_keys(job.id)
    rows = await db.xreadgroup(GROUP, "prior", {keys[0]: ">"}, count=1)
    mid, fields = rows[0][1][0]
    assert fields[b"id"] == job.id.encode()
    request = (job.id, mid, fields[b"gen"], "prior", "token")
    _, _, fence, _ = await db.eval(scripts.CLAIM, len(keys), *keys, *request, lease, app._ttl)
    return keys, (*request, fence)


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
        if script == scripts.REQUEUE and args[4] == first_job.id:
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
        stop_loading = asyncio.Event()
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
                if stop_loading.is_set():
                    return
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
            stop_loading.set()
            await asyncio.wait_for(producer, 8)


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
            original = await db.hgetall(key)
            if i % 4 == 0:
                await db.set(history, "private-record", ex=30)
            elif i % 4 == 1:
                await db.hset(key, "due", "nan")
            elif i % 4 == 2:
                await db.hset(key, "status", "scheduld")
            else:
                await db.hdel(key, "status")
            bad.append((job, key, history, original, await db.hgetall(key)))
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
            assert "private-record" not in caplog.text
            assert "分区 0，操作 scheduled，原因 WRONGTYPE" in caplog.text
            assert "分区 0，操作 scheduled，原因 BADRECORD" in caplog.text
            for job, key, history, original, damaged in bad:
                assert await db.hgetall(key) == damaged
                assert await db.zscore(app.route.prefix(0) + "scheduled", job.id) is not None
                await db.delete(history)
                await db.hset(key, mapping=original)
            assert [await job.result(timeout=8) for job, *_ in bad] == list(range(40))


@pytest.mark.parametrize("transition", ["cancel", "recover", "finish", "retry"])
async def test_transition_never_cleans_another_jobs_message(app, transition):
    @app.task()
    async def once():
        return "ok"

    db = await app._db()
    damaged = await app.enqueue("once", options=EnqueueOptions(key_at(app, 0, "damaged-link")))
    keys = await app._transition_keys(damaged.id)
    stream, key, leases, *_ = keys
    if transition != "cancel":
        _, proof = await claim_for_test(app, damaged)
    healthy = await app.enqueue("once", options=EnqueueOptions(key_at(app, 0, "healthy-link")))
    healthy_mid = await db.hget(app._keys(healthy.id)[1], "mid")
    await db.hset(key, "mid", healthy_mid)
    if transition == "recover":
        await db.hset(key, "until", "1")
        await db.zadd(leases, {damaged.id: 1})
    before = await db.hgetall(key)
    ready = await db.xrange(stream)
    pending = await db.xpending(stream, GROUP)
    indexed = await db.zscore(leases, damaged.id)
    with pytest.raises(ResponseError, match="BADRECORD invalid message reference"):
        if transition == "cancel":
            await damaged.cancel()
        elif transition == "recover":
            await db.eval(scripts.RECOVER, len(keys), *keys, damaged.id, app._ttl)
        else:
            forged_proof = (proof[0], healthy_mid, *proof[2:])
            status, output = (
                ("failed", "handler_error") if transition == "retry" else ("succeeded", "1")
            )
            await db.eval(
                scripts.FINISH, len(keys), *keys, *forged_proof, status, output, app._ttl, 1, 100
            )
    assert await db.hgetall(key) == before
    assert await db.xrange(stream) == ready
    assert await db.xpending(stream, GROUP) == pending
    assert await db.zscore(leases, damaged.id) == indexed
    assert await damaged.history() == []
    async with running(Worker(app)):
        assert await healthy.result(timeout=4) == "ok"


@pytest.mark.parametrize("damage", ["missing_mid", "invalid_gen", "stale_mid"])
async def test_claim_and_requeue_preserve_uncertain_pending_message(app, damage):
    @app.task()
    async def once(ctx: TaskContext):
        return ctx.attempt

    db = await app._db()
    job = await once.enqueue()
    keys = await app._transition_keys(job.id)
    stream, key, leases, *_ = keys
    rows = await db.xreadgroup(GROUP, "prior", {stream: ">"}, count=1)
    mid, fields = rows[0][1][0]
    gen = fields[b"gen"]
    if damage == "missing_mid":
        await db.hdel(key, "mid")
    elif damage == "invalid_gen":
        await db.hset(key, "gen", "nan")
    else:
        await db.hset(key, "mid", "1-1")
    before = await db.hgetall(key)
    with pytest.raises(ResponseError, match="BADRECORD invalid message reference"):
        await db.eval(
            scripts.CLAIM, len(keys), *keys, job.id, mid, gen, "prior", "token", 100, app._ttl
        )
    with pytest.raises(ResponseError, match="BADRECORD invalid message reference"):
        await db.eval(scripts.REQUEUE, 3, stream, key, leases, job.id, mid, gen, "prior", 0)
    assert await db.hgetall(key) == before
    assert await db.xrange(stream) == [(mid, fields)]
    assert (await db.xpending(stream, GROUP))["pending"] == 1
    await db.hset(key, mapping={"mid": mid, "gen": gen})
    assert await db.eval(scripts.REQUEUE, 3, stream, key, leases, job.id, mid, gen, "prior", 0)
    async with running(Worker(app)):
        assert await job.result(timeout=4) == 1


async def test_pending_repairs_missing_lease_without_transfer(app):
    @app.task()
    async def once(ctx: TaskContext):
        return ctx.attempt

    db = await app._db()
    job = await once.enqueue()
    keys, proof = await claim_for_test(app, job, lease=250)
    stream, key, leases, *_ = keys
    mid, gen = proof[1:3]
    assert await db.zrem(leases, job.id)
    assert not await db.eval(scripts.REQUEUE, 3, stream, key, leases, job.id, mid, gen, "", 0)
    assert await db.zscore(leases, job.id) == int(await db.hget(key, "until"))
    rows = await db.xpending_range(stream, GROUP, mid, mid, 1)
    assert rows[0]["consumer"] == b"prior" and rows[0]["times_delivered"] == 1
    assert await db.zrem(leases, job.id)
    async with running(Worker(app, lease=0.25, poll_interval=0.02)):
        assert await job.result(timeout=4) == 2


async def test_recovery_skips_many_corrupt_leases(app, caplog):
    @app.task(max_retries=1, retry_delay=0.05)
    async def once(ctx: TaskContext, retry=False):
        if retry and ctx.attempt == 1:
            raise ValueError
        return ctx.attempt

    db = await app._db()
    broken = []
    for i in range(40):
        job = await app.enqueue("once", options=EnqueueOptions(key_at(app, 0, i)))
        keys, proof = await claim_for_test(app, job)
        _, key, leases, *_ = keys
        await db.hset(key, "until", "1")
        if i % 4 == 0:
            await db.hset(key, "lost", "1.5")
        elif i % 4 == 1:
            await db.hset(key, "until", "nan")
        elif i % 4 == 2:
            await db.hset(key, "status", "runnng")
        else:
            await db.hdel(key, "status")
        await db.zadd(leases, {job.id: 1})
        broken.append((job, keys, proof[1], await db.hgetall(key)))

    eligible = await app.enqueue("once", options=EnqueueOptions(key_at(app, 0, "recoverable")))
    eligible_keys, _ = await claim_for_test(app, eligible)
    await db.hset(eligible_keys[1], "until", "2")
    await db.zadd(eligible_keys[2], {eligible.id: 2})
    retry = await app.enqueue(
        "once", [True], options=EnqueueOptions(key_at(app, 1, "retry"), delay=0.05)
    )
    async with running(Worker(app, poll_interval=0.02)):
        assert await eligible.result(timeout=5) == 2
        assert await retry.result(timeout=5) == 2
    for job, (stream, key, leases, _, _, history, *_), mid, snapshot in broken:
        assert await db.hgetall(key) == snapshot
        assert await db.zscore(leases, job.id) == 1
        assert await db.lrange(history, 0, -1) == []
        assert await db.xrange(stream, mid, mid)
    assert "分区 0，操作 leases，原因 BADRECORD" in caplog.text
    assert "1.5" not in caplog.text and "runnng" not in caplog.text


@pytest.mark.parametrize("point", ["read", "claim", "heartbeat", "finish"])
async def test_connected_worker_propagates_redis_access_errors(app, monkeypatch, point):
    error = AuthenticationError if point == "read" else NoPermissionError

    @app.task()
    async def task():
        if point == "heartbeat":
            await asyncio.Event().wait()

    await task.enqueue()
    db = await app._db()
    evaluate = db.eval
    failing_script = {
        "claim": scripts.CLAIM,
        "heartbeat": scripts.HEARTBEAT,
        "finish": scripts.FINISH,
    }

    async def reject_read(*args, **kwargs):
        raise error("访问被拒绝")

    async def reject_eval(script, *args):
        if script == failing_script[point]:
            raise error("访问被拒绝")
        return await evaluate(script, *args)

    if point == "read":
        monkeypatch.setattr(db, "xreadgroup", reject_read)
    else:
        monkeypatch.setattr(db, "eval", reject_eval)
    with pytest.raises(error, match="访问被拒绝"):
        await asyncio.wait_for(Worker(app, lease=0.25, poll_interval=0.02).run(), 3)
