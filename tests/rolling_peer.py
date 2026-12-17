"""供 rolling_upgrade.py 在已安装发行包的隔离解释器中启动。"""

import asyncio
import json
import os
import sys
from dataclasses import asdict
from importlib.metadata import version
from typing import Any

import runrill
from runrill import EnqueueOptions, IdempotencyConflict, Runrill, TaskContext, Worker

LEASE = 1.0
RETRY_DELAY = 4.0
GRACE = 6.0


class Peer:
    def __init__(self, app: Runrill, lease: float) -> None:
        self.app = app
        self.version = version("runrill")
        self.worker = Worker(app, concurrency=2, lease=lease, shutdown_timeout=GRACE)
        self.runner: asyncio.Task[None] | None = None
        self.releases: dict[str, asyncio.Event] = {}
        self.read_ready = asyncio.Event()
        self.read_release = asyncio.Event()
        self.read_mid: str | None = None

        @app.task()
        async def short(ctx: TaskContext, payload: str) -> dict[str, Any]:
            await self.progress(ctx, 100)
            return self.result(ctx, payload)

        @app.task(timeout=20)
        async def long(ctx: TaskContext, payload: str) -> dict[str, Any]:
            release = self.releases.setdefault(ctx.job_id, asyncio.Event())
            await self.progress(ctx, 10)
            await release.wait()
            await self.progress(ctx, 100)
            return self.result(ctx, payload)

        @app.task(max_retries=1, retry_delay=RETRY_DELAY)
        async def retry(ctx: TaskContext, payload: str) -> dict[str, Any]:
            await self.progress(ctx, 20 if ctx.attempt == 1 else 100)
            if ctx.attempt == 1:
                raise RuntimeError("验证跨版本重试")
            return self.result(ctx, payload)

        @app.task(timeout=20)
        async def recover(ctx: TaskContext, payload: str) -> dict[str, Any]:
            if ctx.attempt == 1:
                await self.progress(ctx, 10)
                await asyncio.Event().wait()
            await self.progress(ctx, 100)
            return self.result(ctx, payload)

    async def progress(self, ctx: TaskContext, percent: int) -> None:
        await ctx.update_progress(percent, self.version, stage=str(os.getpid()))

    def result(self, ctx: TaskContext, payload: str) -> dict[str, Any]:
        return {
            "version": self.version,
            "pid": os.getpid(),
            "attempt": ctx.attempt,
            "payload": payload,
        }

    async def pause_read(self, job_id: str) -> None:
        if self.runner is not None:
            raise RuntimeError("请在启动 Worker 前准备暂停读取")
        db = await self.app._db()
        xreadgroup = db.xreadgroup

        async def read(*args: Any, **kwargs: Any) -> Any:
            rows = await xreadgroup(*args, **kwargs)
            for _, entries in rows:
                for mid, fields in entries:
                    if fields.get(b"id") == job_id.encode():
                        self.read_mid = mid.decode("ascii")
                        self.read_ready.set()
                        await self.read_release.wait()
            return rows

        db.xreadgroup = read

    async def delivery(self, job_id: str) -> dict[str, Any]:
        db = await self.app._db()
        stream, job_key, *_ = self.app._keys(job_id)
        # 在同一 Redis 节点上原子读取时间、任务字段及此消息的 PEL 条目。
        current, pending, timestamp = await db.eval(
            """
            local row = redis.call('HMGET', KEYS[2], 'status', 'mid', 'gen', 'attempt')
            local pending = redis.call('XPENDING', KEYS[1], 'workers', row[2], row[2], 1)
            return {row, pending, redis.call('TIME')}
            """,
            2,
            stream,
            job_key,
        )
        status, mid, generation, attempt = current
        sec, usec = timestamp
        entry = None
        if pending:
            _, consumer, idle, deliveries = pending[0]
            entry = {
                "consumer": consumer.decode("ascii"),
                "idle_ms": idle,
                "deliveries": deliveries,
            }
        return {
            "status": status.decode("ascii"),
            "mid": mid.decode("ascii"),
            "generation": int(generation),
            "attempt": int(attempt),
            "pending": entry,
            "observed_ms": int(sec) * 1000 + int(usec) // 1000,
        }

    async def command(self, action: str, **params: Any) -> Any:
        if action == "start":
            if self.runner is not None:
                raise RuntimeError("Worker 已启动")
            self.runner = asyncio.create_task(self.worker.run())
            return True
        if action == "stop":
            self.worker.stop()
            return True
        if action == "pause_read":
            await self.pause_read(params["job_id"])
            return True
        if action == "await_read":
            await asyncio.wait_for(self.read_ready.wait(), 10)
            return {"mid": self.read_mid, "owner": self.worker._owner}
        if action == "resume_read":
            self.read_release.set()
            return True
        if action == "drain":
            if self.runner is None:
                raise RuntimeError("Worker 未启动")
            await self.runner
            return True
        if action == "enqueue":
            try:
                job = await self.app.enqueue(
                    params["task"],
                    [params["payload"]],
                    options=EnqueueOptions(
                        idempotency_key=params.get("key"), delay=params.get("delay")
                    ),
                )
            except IdempotencyConflict:
                return {"conflict": True}
            return job.id
        if action == "queue":
            return await self.queue()
        job = self.app.get_job(params["job_id"])
        if action == "delivery":
            return await self.delivery(job.id)
        if action in {"lease", "due"}:
            db = await self.app._db()
            keys = self.app._keys(job.id)
            return await db.zscore(keys[2 if action == "lease" else 3], job.id)
        if action == "release":
            self.releases[job.id].set()
            return True
        if action == "snapshot":
            progress = await job.progress()
            return {
                "status": await job.status(),
                "progress": asdict(progress) if progress else None,
            }
        if action == "completed":
            result = await job.result(timeout=15)
            async with asyncio.timeout(5):
                updates = [asdict(update) async for update in job.watch()]
                resumed = [asdict(update) async for update in job.watch(after=1)]
            if resumed != updates[1:]:
                raise RuntimeError(f"任务订阅续读不一致：{job.id}")
            return {
                "id": job.id,
                "result": result,
                "history": await job.history(),
                "progress": updates,
            }
        raise ValueError(f"未知操作：{action}")

    async def queue(self) -> list[dict[str, Any]]:
        db = await self.app._db()
        rows = []
        for index in range(self.app.route.partitions):
            prefix = self.app.route.prefix(index)
            stream = prefix + "ready"
            groups = await db.xinfo_groups(stream)
            rows.append(
                {
                    "partition": index,
                    "groups": [row["name"].decode("utf-8") for row in groups],
                    "consumers": sum(row["consumers"] for row in groups),
                    "pending": (await db.xpending(stream, "workers"))["pending"],
                    "ready": await db.xlen(stream),
                    "leases": await db.zcard(prefix + "leases"),
                    "scheduled": await db.zcard(prefix + "scheduled"),
                    "dead": await db.zcard(prefix + "dlq"),
                }
            )
        return rows

    async def close(self) -> None:
        self.worker.stop()
        self.read_release.set()
        for release in self.releases.values():
            release.set()
        if self.runner is not None:
            await self.runner


async def main(namespace: str, settings: dict[str, Any], lease: float) -> None:
    async with Runrill(namespace=namespace, partitions=4, **settings) as app:
        peer = Peer(app, lease)
        print(
            json.dumps(
                {
                    "version": peer.version,
                    "pid": os.getpid(),
                    "executable": sys.executable,
                    "import_path": runrill.__file__,
                }
            ),
            flush=True,
        )
        try:
            while request := await asyncio.to_thread(sys.stdin.readline):
                reply = await peer.command(**json.loads(request))
                print(json.dumps(reply), flush=True)
        finally:
            await peer.close()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], json.loads(sys.argv[2]), float(sys.argv[3])))
