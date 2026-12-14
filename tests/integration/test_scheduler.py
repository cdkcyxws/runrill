"""本机多进程调度、时刻去重、停机合并和积压恢复。"""

import asyncio
import json
import os
import sys
from uuid import uuid4

import pytest

from runrill import ConfigurationError, Runrill, Worker
from runrill._scheduler import Scheduler


def _register(app, *, interval=0.12, overlap="allow"):
    @app.task()
    async def report(value, *, units):
        return [value, units]

    scheduler = Scheduler(app, poll_interval=0.02)
    scheduler.add("reports", "report", [11], {"units": "ms"}, interval=interval, overlap=overlap)
    return scheduler


async def _child(mode, namespace):
    async with Runrill(namespace=namespace, **mode) as app:
        scheduler = _register(app)
        await scheduler._tick(scheduler._schedules["reports"])
        print("ready", flush=True)
        await scheduler.run()


async def _wait_count(db, stream, minimum):
    async with asyncio.timeout(10):
        while True:
            count = await db.xlen(stream)
            if count >= minimum:
                return count
            await asyncio.sleep(0.03)


async def test_two_processes_and_kill(app, mode):
    _register(app)
    db = await app._db()
    stream = app._keys(app.route.new_id("reports"))[0]
    children = []
    try:
        for _ in range(2):
            proc = await asyncio.create_subprocess_exec(
                sys.executable,
                __file__,
                json.dumps(mode),
                app.route.namespace,
                stdout=asyncio.subprocess.PIPE,
            )
            children.append(proc)
        for proc in children:
            assert (await asyncio.wait_for(proc.stdout.readline(), 30)).strip() == b"ready"
        await _wait_count(db, stream, await db.xlen(stream) + 4)
        assert all(proc.returncode is None for proc in children)
        children[0].kill()
        assert await asyncio.wait_for(children[0].wait(), 10) != 0
        await _wait_count(db, stream, await db.xlen(stream) + 3)
        assert children[1].returncode is None
    finally:
        for proc in children:
            if proc.returncode is None:
                proc.kill()
            await asyncio.wait_for(proc.wait(), 10)

    jobs = [app.get_job(fields[b"id"].decode()) for _, fields in await db.xrange(stream)]
    occurrences = []
    for job in jobs:
        key = app._keys(job.id)[1]
        occurrence, created = await db.hmget(key, ["occurrence", "created"])
        schedule_id, due = occurrence.split(b":")
        assert schedule_id == b"reports" and int(due) <= int(created)
        occurrences.append(int(due))
    assert occurrences == sorted(set(occurrences))
    assert len(occurrences) >= 7
    assert all((due - occurrences[0]) % 120 == 0 for due in occurrences)
    worker = Worker(app)
    runner = asyncio.create_task(worker.run())
    try:
        for job in jobs:
            assert await job.result(timeout=10) == [11, "ms"]
    finally:
        worker.stop()
        await asyncio.wait_for(runner, 10)


async def test_skip_coalesce_and_configuration_guard(app):
    scheduler = _register(app, interval=0.05, overlap="skip")
    entry = scheduler._schedules["reports"]
    db = await app._db()
    stream = app._keys(app.route.new_id("reports"))[0]
    await scheduler._tick(entry)
    assert await db.xlen(stream) == 0
    first_due = int(await db.hget(entry.key, "next"))
    await asyncio.sleep(0.22)
    await scheduler._tick(entry)
    following, last = await db.hmget(entry.key, ["next", "last"])
    assert int(following) >= first_due + 200
    assert await db.xlen(stream) == 1
    await asyncio.sleep(0.08)
    await scheduler._tick(entry)
    assert int(await db.hget(entry.key, "next")) > int(following)
    assert await db.hget(entry.key, "last") == last
    assert await db.xlen(stream) == 1
    conflict = Scheduler(app)
    conflict.add("reports", "report", [11], {"units": "ms"}, interval=10)
    with pytest.raises(ConfigurationError):
        await asyncio.wait_for(conflict.run(), 3)

    worker = Worker(app)
    runner = asyncio.create_task(worker.run())
    try:
        assert await app.get_job(last.decode()).result(timeout=5) == [11, "ms"]
        polling = asyncio.create_task(scheduler.run())
        try:
            async with asyncio.timeout(5):
                while True:
                    current = await db.hget(entry.key, "last")
                    if current != last:
                        break
                    await asyncio.sleep(0.03)
            assert await app.get_job(current.decode()).result(timeout=5) == [11, "ms"]
        finally:
            scheduler.stop()
            await asyncio.wait_for(polling, 5)
    finally:
        worker.stop()
        await asyncio.wait_for(runner, 5)


async def test_capacity_keeps_due_cursor(mode):
    async with Runrill(namespace=uuid4().hex, partitions=1, max_pending=1, **mode) as app:
        scheduler = _register(app, interval=0.05)
        entry = scheduler._schedules["reports"]
        existing = await app.enqueue("report", [1], {"units": "s"})
        db = await app._db()
        await scheduler._tick(entry)
        due = await db.hget(entry.key, "next")
        await asyncio.sleep(0.08)
        await scheduler._tick(entry)
        assert await db.hmget(entry.key, ["next", "last"]) == [due, None]
        worker = Worker(app)
        runner = asyncio.create_task(worker.run())
        try:
            assert await existing.result(timeout=5) == [1, "s"]
            await scheduler._tick(entry)
            job = app.get_job((await db.hget(entry.key, "last")).decode())
            assert await db.hget(app._keys(job.id)[1], "occurrence") == b"reports:" + due
            assert await job.result(timeout=5) == [11, "ms"]
        finally:
            worker.stop()
            await asyncio.wait_for(runner, 5)


if __name__ == "__main__" and os.getenv("RUNRILL_LAB") == "1":
    asyncio.run(_child(json.loads(sys.argv[1]), sys.argv[2]))
