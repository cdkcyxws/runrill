"""在已启动的独占实验环境测量分区延迟和 Redis 命令数。输出每个场景一行 JSON。"""

import argparse
import asyncio
import json
import platform
import statistics
import time
from collections import Counter
from importlib.metadata import version
from uuid import uuid4

from failover import checked_container
from redis.asyncio import RedisCluster

from runrill import EnqueueOptions, Runrill, TaskContext, Worker

MODES = {
    "standalone": {"url": "redis://127.0.0.1:16379"},
    "sentinel": {
        "sentinels": [("127.0.0.1", p) for p in range(26380, 26383)],
        "service_name": "runrill",
    },
    "cluster": {"url": "redis://127.0.0.1:17300/0", "cluster": True},
}
PARTITIONS = (4, 32, 64, 128, 256)


def key_for(app, partition, index):
    for nonce in range(100_000):
        key = f"bench-{index}-{nonce}"
        if app.route.parse(app.route.new_id(key)) == partition:
            return key
    raise AssertionError("无法生成指定分区的幂等键")


async def command_counts(db):
    counts = Counter()
    if isinstance(db, RedisCluster):
        stats = (await db.info("commandstats", target_nodes=RedisCluster.PRIMARIES)).values()
    else:
        stats = [await db.info("commandstats")]
    for node in stats:
        counts.update({k[8:]: int(v["calls"]) for k, v in node.items() if k.startswith("cmdstat_")})
    counts.pop("info", None)
    return counts


async def wait_empty(db, streams, runner):
    async with asyncio.timeout(600):
        for stream in streams:
            while await db.xlen(stream):
                if runner.done():
                    runner.result()
                    raise AssertionError("Worker 提前退出")
                await asyncio.sleep(0.005)


async def maintenance(app, db, concurrency):
    """在最后一个分区测到期调度和主动停机后的租约接手。"""
    started = asyncio.Event()

    @app.task()
    async def held(ctx: TaskContext):
        if ctx.attempt == 1:
            started.set()
            await asyncio.Event().wait()
        return time.perf_counter()

    @app.task()
    async def delayed():
        return time.perf_counter()

    first = Worker(app, lease=0.5, concurrency=concurrency, shutdown_timeout=0.02)
    held_job = await app.enqueue(
        "held", options=EnqueueOptions(key_for(app, app.route.partitions - 1, "held"))
    )
    job_keys = app._keys(held_job.id)
    first_run = asyncio.create_task(first.run())
    try:
        await asyncio.wait_for(started.wait(), 600)
    finally:
        first.stop()
        await first_run
    lease_due = int(await db.hget(job_keys[1], "until"))
    delayed_job = await app.enqueue(
        "delayed",
        options=EnqueueOptions(key_for(app, app.route.partitions - 1, "delay"), delay=0.1),
    )
    scheduled_due = int(await db.hget(app._keys(delayed_job.id)[1], "due"))
    anchor = time.perf_counter()
    if isinstance(db, RedisCluster):
        sec, micros = await db.time(target_nodes=db.get_node_from_key(job_keys[0]))
    else:
        sec, micros = await db.time()
    redis_now = sec * 1000 + micros / 1000
    worker = Worker(app, lease=0.5, concurrency=concurrency)
    runner = asyncio.create_task(worker.run())
    try:
        recovered_at, promoted_at = await asyncio.gather(
            held_job.result(timeout=600), delayed_job.result(timeout=600)
        )
    finally:
        worker.stop()
        await runner
    idle_ms = 350
    idle_worker = Worker(app, concurrency=concurrency)
    runner = asyncio.create_task(idle_worker.run())
    try:
        await asyncio.sleep(0.2)
        before = await command_counts(db)
        idle_start = time.perf_counter()
        await asyncio.sleep(idle_ms / 1000)
        idle_counts = await command_counts(db) - before
        idle_ms = round((time.perf_counter() - idle_start) * 1000, 1)
    finally:
        idle_worker.stop()
        await runner
    return {
        "schedule_lateness_ms": round((promoted_at - anchor) * 1000 - scheduled_due + redis_now, 1),
        "lease_recovery_lateness_ms": round(
            (recovered_at - anchor) * 1000 - lease_due + redis_now, 1
        ),
        "idle_sample_ms": idle_ms,
        "idle_redis_commands": sum(idle_counts.values()),
        "idle_command_counts": dict(idle_counts),
    }


async def measure(mode, partitions, distribution, case, count, concurrency):
    latencies = []
    submitted = {}
    tasks_before = set(asyncio.all_tasks())
    async with Runrill(namespace=uuid4().hex, partitions=partitions, **MODES[mode]) as app:
        db = await app._db()
        if case == "maintenance":
            metrics = await maintenance(app, db, concurrency)
        else:

            @app.task()
            async def process(i):
                latencies.append((time.perf_counter() - submitted[i]) * 1000)
                if case == "load":
                    await asyncio.sleep(0.001)
                return i

            options = [
                EnqueueOptions(
                    key_for(app, i * partitions // count if distribution == "even" else 0, i)
                )
                for i in range(count)
            ]
            streams = {
                app.route.prefix(app.route.parse(app.route.new_id(o.idempotency_key))) + "ready"
                for o in options
            }
            worker = Worker(app, concurrency=concurrency)
            jobs = []
            if case == "cold":
                for i, option in enumerate(options):
                    jobs.append(await app.enqueue("process", [i], options=option))
            before = await command_counts(db)
            begin = time.perf_counter()
            runner = asyncio.create_task(worker.run())
            try:
                if case == "cold":
                    submitted.update(dict.fromkeys(range(count), begin))
                else:
                    for i, option in enumerate(options):
                        submitted[i] = time.perf_counter()
                        jobs.append(await app.enqueue("process", [i], options=option))
                await wait_empty(db, streams, runner)
                drain_ms = (time.perf_counter() - begin) * 1000
                counts = await command_counts(db) - before
            finally:
                worker.stop()
                await runner
            assert len(latencies) == count
            assert [await job.result(timeout=2) for job in jobs] == list(range(count))
            metrics = {
                "handler_start_min_ms": round(min(latencies), 1),
                "handler_start_p50_ms": round(statistics.median(latencies), 1),
                "handler_start_p95_ms": round(
                    statistics.quantiles(latencies, n=100, method="inclusive")[94], 1
                ),
                "handler_start_max_ms": round(max(latencies), 1),
                "drain_ms": round(drain_ms, 1),
                "redis_commands": sum(counts.values()),
                "command_counts": dict(counts),
            }
        pending = 0
        consumers = 0
        for p in range(partitions):
            stream = app.route.prefix(p) + "ready"
            pending += (await db.xpending(stream, "workers"))["pending"]
            consumers += len(await db.xinfo_consumers(stream, "workers"))
        assert pending == 0
    await asyncio.sleep(0)
    print(
        json.dumps(
            {
                "mode": mode,
                "runrill": version("runrill"),
                "python": platform.python_version(),
                "client": version("redis"),
                "partitions": partitions,
                "distribution": distribution,
                "case": case,
                "count": count,
                "concurrency": concurrency,
                "pending": pending,
                "consumers_after_stop": consumers,
                "remaining_tasks": len(set(asyncio.all_tasks()) - tasks_before),
                **metrics,
            }
        ),
        flush=True,
    )


async def main(args):
    for mode in args.mode or MODES:
        for partitions in args.partitions or PARTITIONS:
            for case in args.case or ("cold", "load", "maintenance"):
                count = args.count if args.count is not None else (16 if case == "cold" else 256)
                await measure(mode, partitions, args.distribution, case, count, args.concurrency)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", action="append", choices=MODES)
    parser.add_argument(
        "--partitions", action="append", type=int, choices=range(1, 257), metavar="N"
    )
    parser.add_argument("--case", action="append", choices=("cold", "load", "maintenance"))
    parser.add_argument("--distribution", choices=("even", "concentrated"), default="even")
    parser.add_argument("--count", type=int)
    parser.add_argument("--concurrency", type=int, default=8)
    args = parser.parse_args()
    if args.count is not None and args.count < 2:
        parser.error("任务数至少为 2")
    if not 1 <= args.concurrency <= 1024:
        parser.error("并发数必须为 1–1024")
    if not __debug__:
        raise RuntimeError("请启用断言")
    checked_container()
    asyncio.run(main(args))
