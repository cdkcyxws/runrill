"""可由命令行导入的独立 Worker 配置。作为脚本运行时只投递并等待结果。"""

import asyncio
import os

from runrill import Runrill, Scheduler, TaskContext

app = Runrill(os.getenv("RUNRILL_REDIS_URL", "redis://127.0.0.1:6379/0"), namespace="example")


@app.task(timeout=10, max_retries=2, retry_delay=0.5)
async def summarize(ctx: TaskContext, values: list[int]) -> dict[str, int]:
    await ctx.update_progress(25, stage="read")
    total = sum(values)
    await ctx.update_progress(100, stage="done")
    return {"count": len(values), "sum": total}


scheduler = Scheduler(app)
scheduler.add("hourly", "summarize", args=[[10, 20, 12]], cron="0 * * * *")


async def submit() -> None:
    async with app:
        job = await summarize.enqueue([10, 20, 12])
        print(job.id, flush=True)
        print(await job.result(timeout=30))


if __name__ == "__main__":
    asyncio.run(submit())
