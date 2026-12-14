"""从项目目录外启动实际安装的命令行程序，独占临时应用目录和队列。"""

import asyncio
import importlib.util
import json
import os
import signal
import sys
from collections import Counter
from contextlib import asynccontextmanager
from hashlib import sha256
from uuid import uuid4

import pytest

from runrill import JobFailed, Status

_APPLICATION = """
import asyncio
import os
from pathlib import Path
from runrill import Runrill, Scheduler, TaskContext

app = Runrill(namespace=namespace, partitions=1, **mode)

@app.task()
async def held(ctx: TaskContext, value):
    await ctx.update_progress(10, str(os.getpid()))
    release = Path(__file__).with_name("release")
    async with asyncio.timeout(60):
        while not await asyncio.to_thread(release.exists):
            await asyncio.sleep(0.05)
    return [os.getpid(), value]

@app.task()
async def fragile(ctx: TaskContext, value):
    if not await app.get_job(ctx.job_id).parent_id():
        raise RuntimeError("cli-canary-failure " + value)
    return "cli-canary-result"

@app.task()
async def tick():
    return "cli-canary-clock"

scheduler = Scheduler(app, poll_interval=0.05)
scheduler.add("clock", "tick", interval=0.15)
"""


@pytest.fixture
def directory(tmp_path, mode):
    folder = tmp_path / "trusted app"
    folder.mkdir()
    path = folder / "tasks_cli.py"
    path.write_text(
        f"namespace = {uuid4().hex!r}\nmode = {mode!r}\n" + _APPLICATION, encoding="utf-8"
    )
    return folder


@pytest.fixture
async def cli_app(directory):
    spec = importlib.util.spec_from_file_location("tasks_cli", directory / "tasks_cli.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    async with module.app as app:
        yield app


async def _spawn(directory, *args):
    return await asyncio.create_subprocess_exec(
        sys.executable,
        "-X",
        "utf8",
        "-m",
        "runrill",
        *args,
        "--app-dir",
        str(directory),
        cwd=directory.parent,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )


def _safe(data):
    assert b"cli-canary-" not in data
    assert b"Traceback" not in data


async def _collect(proc, code=0):
    try:
        out, err = await asyncio.wait_for(proc.communicate(), 30)
    finally:
        if proc.returncode is None:
            proc.kill()
            await asyncio.wait_for(proc.wait(), 10)
    _safe(out)
    _safe(err)
    assert proc.returncode == code, (out, err)
    if code:
        assert err
        for line in err.splitlines():
            assert isinstance(json.loads(line), dict)
    return [json.loads(line) for line in out.splitlines()]


async def _command(directory, command, *args, code=0):
    proc = await _spawn(directory, command, "tasks_cli:app", *args)
    rows = await _collect(proc, code)
    if not code:
        assert len(rows) == 1
        return rows[0]


@asynccontextmanager
async def _service(directory, role, count=1):
    stop_file = directory / ("stop-" + role)
    target = "tasks_cli:scheduler" if role == "scheduler" else "tasks_cli:app"
    options = (
        []
        if role == "scheduler"
        else [
            "--processes",
            str(count),
            "--concurrency",
            "2",
            "--shutdown-timeout",
            "10",
            "--lease",
            "3",
        ]
    )
    proc = await _spawn(directory, role, target, *options, "--stop-file", str(stop_file))
    stopping = False

    async def stop():
        nonlocal stopping
        if stopping or proc.returncode is not None:
            return
        stopping = True
        if os.name == "nt":
            await asyncio.to_thread(stop_file.touch)
        else:
            proc.send_signal(signal.SIGTERM)

    pids = set()
    try:
        for _ in range(count):
            line = await asyncio.wait_for(proc.stdout.readline(), 30)
            _safe(line)
            event = json.loads(line)
            assert (event["event"], event["role"]) == ("started", role)
            pids.add(event["pid"])
        assert len(pids) == count and proc.pid not in pids
        yield pids, stop
    finally:
        await stop()
        events = await _collect(proc)
        assert {e["pid"] for e in events if e["event"] == "stopped"} == pids


async def test_multiprocess_drain(directory, cli_app):
    async with _service(directory, "worker", 2) as (pids, stop):
        jobs = [await cli_app.enqueue("held", ["cli-canary-input"]) for _ in range(5)]
        async with asyncio.timeout(15):
            while True:
                updates = [await job.progress() for job in jobs]
                if sum(item is not None for item in updates) >= 4:
                    break
                await asyncio.sleep(0.05)
        assert Counter(int(item.message) for item in updates if item) == {pid: 2 for pid in pids}
        assert await jobs[-1].status() == Status.QUEUED
        await stop()
        await asyncio.sleep(0.6)
        await asyncio.to_thread((directory / "release").touch)
    for job in jobs[:4]:
        pid, value = await job.result(timeout=5)
        assert pid in pids and value == "cli-canary-input"
        assert len(await job.history()) == 1
    assert await jobs[-1].status() == Status.QUEUED
    assert await jobs[-1].cancel()


async def test_redrive_and_scheduler(directory, cli_app):
    db = await cli_app._db()
    prefix = cli_app.route.prefix(0)
    async with _service(directory, "worker"):
        failed = await cli_app.enqueue("fragile", ["cli-canary-argument"])
        with pytest.raises(JobFailed, match="handler_error"):
            await failed.result(timeout=10)
        assert await _command(directory, "status", failed.id) == {
            "job_id": failed.id,
            "status": "failed",
        }
        assert (await _command(directory, "dead", "--partition", "0"))["jobs"] == [failed.id]
        key = "cli-canary-key"
        redrive = ("redrive", failed.id, "--idempotency-key", key)
        await _command(directory, *redrive, code=2)
        assert await db.get(prefix + "idem:" + sha256(key.encode()).hexdigest()) is None
        response = await _command(directory, *redrive, "--confirm")
        assert response["parent_id"] == failed.id and response["job_id"] != failed.id
        retried = cli_app.get_job(response["job_id"])
        assert await retried.parent_id() == failed.id
        assert await retried.result(timeout=10) == "cli-canary-result"
        assert await _command(directory, *redrive, "--confirm") == response
        assert (await _command(directory, "status", retried.id))["status"] == "succeeded"
        async with _service(directory, "scheduler"):
            async with asyncio.timeout(10):
                while True:
                    last = await db.hget(prefix + "schedule:clock", "last")
                    if last:
                        break
                    await asyncio.sleep(0.05)
            assert await cli_app.get_job(last.decode()).result(timeout=5) == "cli-canary-clock"


async def test_startup_failure_and_usage(tmp_path):
    await asyncio.to_thread(
        (tmp_path / "bad_app.py").write_text,
        "raise RuntimeError('cli-canary-import')\n",
        encoding="utf-8",
    )
    await _collect(await _spawn(tmp_path, "worker", "bad_app:app"), 1)
    await _collect(
        await _spawn(tmp_path, "worker", "bad_app:app", "--concurrency", "cli-canary-arg"), 2
    )
