# Runrill

[简体中文](https://github.com/cdkcyxws/runrill/blob/main/README.zh-CN.md) · [English Wiki](https://github.com/cdkcyxws/runrill/wiki) · [中文 Wiki](https://github.com/cdkcyxws/runrill/wiki/Home-zh) · [Operations](https://github.com/cdkcyxws/runrill/blob/main/docs/operations.en.md)

Runrill is a native `asyncio` task queue for long-running jobs on Redis Streams. Enqueue an async function’s JSON arguments, then use the job ID to watch progress and read its result from another process. Workers renew execution leases so another worker can recover unfinished jobs after a crash. Delivery is at least once within the retained Redis dataset. Make external effects idempotent because a job can run more than once.

## Install and run a job

Install [Runrill from PyPI](https://pypi.org/project/runrill/) in a Python 3.11+ virtual environment. The only direct runtime dependency is redis-py.

```sh
python -m pip install runrill
```

Upgrading from `0.1.0rc2`? Once `0.1.0` is available on your package index, run `python -m pip install --upgrade runrill` and follow the [rolling upgrade guide](https://github.com/cdkcyxws/runrill/blob/main/docs/operations.en.md). If your index still lists only prereleases, you can try the demo with `python -m pip install runrill==0.1.0rc2`.

Save the following as `demo.py` and run `python demo.py`. It uses a dedicated test Redis at `127.0.0.1:6379` by default. Set `RUNRILL_REDIS_URL` for another standalone test instance. For a source checkout, see [examples/quickstart.py](https://github.com/cdkcyxws/runrill/blob/main/examples/quickstart.py).

```python
import asyncio
import os
from uuid import uuid4

from runrill import Runrill, TaskContext, Worker


async def main() -> None:
    url = os.getenv("RUNRILL_REDIS_URL", "redis://127.0.0.1:6379/0")
    async with Runrill(url, namespace=uuid4().hex) as app:

        @app.task(timeout=30, max_retries=2)
        async def total(ctx: TaskContext, numbers: list[int]) -> int:
            await ctx.update_progress(25, stage="read")
            value = sum(numbers)
            await ctx.update_progress(100, stage="done")
            return value

        worker = Worker(app, concurrency=4)
        runner = asyncio.create_task(worker.run())
        try:
            job = await total.enqueue([10, 20, 12])
            async with asyncio.timeout(10):
                async for update in job.watch():
                    print(f"{update.percent:g}%")
            print(await job.result(timeout=10))
        finally:
            worker.stop()
            await runner


if __name__ == "__main__":
    asyncio.run(main())
```

The output is `25%`, `100%` and `42` on separate lines. The handler reports both progress updates explicitly with `ctx.update_progress()`. It can still fail after reporting `100%`. Use `job.result()` to confirm success and get the return value. Runrill injects the first parameter when it is annotated as `TaskContext`. Handlers can omit it when they need no context. Keep CPU-intensive work off the event loop so other tasks and lease renewals can run.

## Separate the producer and workers

[examples/jobs.py](https://github.com/cdkcyxws/runrill/blob/main/examples/jobs.py) exports an application and a scheduler. From the project directory, start the worker in one terminal. Run the producer in another terminal with the same Redis settings. The scheduler is optional. Pass the absolute path of the examples directory in place of `EXAMPLES_DIR`.

```text
uv run runrill worker jobs:app --app-dir EXAMPLES_DIR --processes 2 --concurrency 8
uv run python examples/jobs.py
uv run runrill scheduler jobs:scheduler --app-dir EXAMPLES_DIR
```

Use only trusted modules. Each process imports the module locally. Redis messages can select registered task names only.

## Submission and results

- `await app.enqueue("total", args=[[10, 20, 12]], options=EnqueueOptions(idempotency_key="batch-42", delay=5))` keeps delivery controls separate from business arguments. Import `EnqueueOptions` from `runrill`. Choose either a delay in seconds or a timezone-aware `run_at`. The Redis server clock determines eligibility.
- An idempotency key is scoped to the queue. Reusing it with the same input and timing returns the original job during retention. Changed input or timing raises `IdempotencyConflict`. A key can be reused after expiry. Use a durable business identifier when side effects matter.
- `app.get_job(job_id)` restores a handle. Await `status()`, `history()`, `progress()` or `result(timeout=...)`. A wait timeout leaves the job running. Task execution timeouts are set on the decorator. Setting `max_retries=2` allows two extra attempts on handler failure or timeout. The retry delay doubles up to 86400 seconds.
- A queued or scheduled job can be cancelled immediately. Running jobs receive a persistent cancellation request. Use `await job.cancel()` and check `ctx.cancelled` inside cooperative tasks. Cancellation cannot undo side effects. A cancelled job raises `JobCancelled` on result retrieval. Failures raise `JobFailed`. Expired or unknown IDs raise `JobNotFound`.
- Use `job.watch(after=revision)` to resume. Progress ranges from 0 to 100. Stage and message are limited to 64 and 256 characters. The latest 100 progress events and 100 completed attempts are retained per job. A cursor older than the event window falls back to the latest snapshot.
- Inputs and results must be JSON values with finite numbers and string object keys. The request envelope and result each have a 256 KiB limit. Do not put secrets in payloads or progress messages.

## Periodic jobs

Register tasks before adding a schedule. A scheduler runs in addition to a worker. For example, `scheduler = Scheduler(app)` followed by `scheduler.add("hourly", "total", args=[[10, 20, 12]], cron="0 * * * *")` schedules execution at the top of every UTC hour. Use `interval=60` for fixed intervals in seconds. Start with `await scheduler.run()` and stop with `scheduler.stop()`.

Use identical definitions across instances. A stable schedule ID binds the task, input and timing. Change the ID when changing the definition. The first run is the next occurrence. Missed occurrences coalesce into one. The default `overlap="skip"` skips an occurrence while the preceding job is active. Choose `"allow"` for overlap.

Cron uses UTC only. Its five fields are minute, hour, day of month, month and weekday (Sunday is 0). Each accepts `*`, a single integer or `*/n` starting from the field minimum. Leave at least one of day of month and weekday unrestricted. There are no local daylight-saving transitions, ranges, lists or named weekdays.

## Delivery and compatibility

Runrill uses at-least-once delivery within the retained Redis dataset. A crash may execute the same job twice. A lease fences stale writes to the queue. It cannot protect an external service from duplicate effects. Use business idempotency or conditional writes. Asynchronous replication, eviction and persistence rollback can lose acknowledged data. The library cannot recover a lost Redis dataset.

The compatibility matrix exercised CPython 3.11–3.15, redis-py 8.1.0 and 8.2.0, and Redis 7.2.17 and 8.12.2 in standalone, Sentinel and Cluster modes. Redis 7.4.12 was also tested. Coverage varies by combination. For ACLs, failover boundaries, retention, graceful shutdown and dead-letter handling, see [Operations](https://github.com/cdkcyxws/runrill/blob/main/docs/operations.en.md).

[Apache License 2.0](https://github.com/cdkcyxws/runrill/blob/main/LICENSE)
