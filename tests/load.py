"""专用实验环境中的积压、并发和资源观测。命令行参数为每个拓扑的任务数。"""

import argparse
import asyncio
import gc
import json
import platform
import statistics
import time
import tracemalloc
from uuid import uuid4

import redis
from failover import checked_container

from runrill import QueueFull, Runrill, Worker


async def measure(mode, options, count):
    app = Runrill(namespace=uuid4().hex, partitions=1, max_pending=count, retention=60, **options)
    active = peak = 0
    latency = []
    start_times = {}
    tasks_before = set(asyncio.all_tasks())
    start_mem = tracemalloc.get_traced_memory()[0]
    tracemalloc.reset_peak()

    @app.task()
    async def process(i, payload):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        try:
            await asyncio.sleep(0.01)
            assert len(payload) == 1024
            latency.append((time.perf_counter() - start_times[i]) * 1000)
            return i
        finally:
            active -= 1

    async def submit(i):
        start_times[i] = time.perf_counter()
        return await process.enqueue(i, "x" * 1024)

    async with app:
        db = await app._db()
        jobs = []
        began = time.perf_counter()
        for i in range(0, count, 16):
            jobs.extend(await asyncio.gather(*(submit(n) for n in range(i, min(i + 16, count)))))
        enqueue = time.perf_counter() - began
        try:
            await submit(count)
        except QueueFull:
            pass
        else:
            raise AssertionError("积压限制未生效")
        ready = app.route.prefix(0) + "ready"
        assert await db.xlen(ready) == count
        stream_bytes = await db.memory_usage(ready)
        worker = Worker(app, concurrency=12, poll_interval=0.01)
        start = time.perf_counter()
        run = asyncio.create_task(worker.run())
        try:
            async with asyncio.timeout(120):
                while await db.xlen(ready):
                    if run.done():
                        run.result()
                        raise AssertionError("Worker 提前退出")
                    await asyncio.sleep(0.02)
        finally:
            worker.stop()
            await run
        elapsed = time.perf_counter() - start
        assert 1 <= peak <= 12 and not active
        pending = (await db.xpending(ready, "workers"))["pending"]
        assert not pending
        assert not await db.xinfo_consumers(ready, "workers")
        assert not await db.zcard(app.route.prefix(0) + "leases")
        for i in range(0, count, 16):
            actual = await asyncio.gather(*(j.result(timeout=2) for j in jobs[i : i + 16]))
            assert actual == list(range(i, min(i + 16, count)))
        assert len(latency) == count
    await asyncio.sleep(0)
    leaked = set(asyncio.all_tasks()) - tasks_before
    assert not leaked, leaked
    print(
        json.dumps(
            {
                "mode": mode,
                "python": platform.python_version(),
                "client": redis.__version__,
                "count": count,
                "peak_active": peak,
                "enqueue_s": round(enqueue, 3),
                "drain_s": round(elapsed, 3),
                "stream_bytes": stream_bytes,
                "python_peak_delta": tracemalloc.get_traced_memory()[1] - start_mem,
                "submit_to_handler_end_p95_ms": round(statistics.quantiles(latency, n=100)[94], 1),
                "pending": pending,
                "leaked_async_tasks": len(leaked),
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=256)
    args = parser.parse_args()
    if not 16 <= args.count <= 10000:
        parser.error("任务数应为 16 至 10000")
    if not __debug__:
        raise RuntimeError("请启用断言")
    checked_container()
    modes = {
        "standalone": {"url": "redis://127.0.0.1:16379"},
        "sentinel": {
            "sentinels": [("127.0.0.1", p) for p in range(26380, 26383)],
            "service_name": "runrill",
        },
        "cluster": {"url": "redis://127.0.0.1:17300", "cluster": True},
    }
    tracemalloc.start()
    for mode, options in modes.items():
        gc.collect()
        asyncio.run(measure(mode, options, args.count))
