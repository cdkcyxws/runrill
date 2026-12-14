"""mypy 校验，业务代码无需传入任务上下文。"""

from typing import assert_type

from runrill import Job, Progress, Runrill, Status, TaskContext

app = Runrill()


@app.task()
async def basic(n: int) -> int:
    return n + 1


@app.task(max_retries=1)
async def contextual(ctx: TaskContext, n: int, *, label: str) -> str:
    await ctx.update_progress(n, label)
    return label


@app.task()
async def empty(ctx: TaskContext) -> None:
    await ctx.update_progress(100)


@app.task(context=False)
async def ordinary(value: object) -> int:
    return int(bool(value))


async def submit() -> None:
    assert_type(await ordinary.enqueue(1), Job[int])
    assert_type(await basic.enqueue(3), Job[int])
    assert_type(await empty.enqueue(), Job[None])
    job = await contextual.enqueue(10, label="ready")
    assert_type(job, Job[str])
    assert_type(await job.result(timeout=5), str)
    assert_type(await job.status(), Status)
    assert_type(await job.progress(), Progress | None)
    async for update in job.watch():
        assert_type(update, Progress)
    await basic.enqueue("bad")  # type: ignore[arg-type]
    await contextual.enqueue(label="missing n")  # type: ignore[call-arg]
