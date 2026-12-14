"""在一个事件循环中运行生产者和 Worker，连接独立的测试 Redis。"""

import asyncio
import os
from uuid import uuid4

from runrill import EnqueueOptions, Runrill, TaskContext, Worker


async def main() -> None:
    url = os.getenv("RUNRILL_REDIS_URL", "redis://127.0.0.1:6379/0")
    async with Runrill(url, namespace="quickstart", retention=300) as app:

        @app.task(timeout=15, max_retries=1)
        async def count(ctx: TaskContext, words: list[str]) -> dict[str, int]:
            await ctx.update_progress(10, "读取输入", stage="read")
            result = {"total": len(words), "unique": len(set(words))}
            await ctx.update_progress(100, "统计完成", stage="done")
            return result

        worker = Worker(app, concurrency=2)
        runner = asyncio.create_task(worker.run())
        try:
            options = EnqueueOptions(idempotency_key=uuid4().hex, delay=0.1)
            args = [["river", "rain", "river"]]
            job = await app.enqueue(count.name, args, options=options)
            duplicate = await app.enqueue(count.name, args, options=options)
            assert job.id == duplicate.id
            async with asyncio.timeout(20):
                async for event in job.watch():
                    print(event.revision, event.percent, event.message)
            result = await app.get_job(job.id).result(timeout=2)
            assert result == {"total": 3, "unique": 2}
            print(result)
        finally:
            worker.stop()
            await runner


if __name__ == "__main__":
    asyncio.run(main())
