# Runrill

[English](https://github.com/cdkcyxws/runrill/blob/main/README.md) · [中文 Wiki](https://github.com/cdkcyxws/runrill/wiki/Home-zh) · [English Wiki](https://github.com/cdkcyxws/runrill/wiki) · [部署和运维](https://github.com/cdkcyxws/runrill/blob/main/docs/operations.md)

Runrill 是基于 Redis Streams 的原生 `asyncio` 任务队列，适合需要跟踪进度的长任务。投递异步函数的 JSON 参数后，其他进程可凭任务编号订阅进度并获取结果。Worker 执行期间续租，崩溃后由接手的 Worker 回收未完成任务。只要 Redis 数据集得以保留，队列采用至少一次投递。同一任务可能重复执行，外部副作用需要业务幂等保护。

## 安装并运行第一个任务

在 Python 3.11+ 虚拟环境中从 [PyPI 安装 Runrill](https://pypi.org/project/runrill/)。唯一直接运行依赖为 redis-py。

```sh
python -m pip install runrill
```

从 `0.1.0rc2` 升级时，请在软件源提供 `0.1.0` 后运行 `python -m pip install --upgrade runrill`，并参考[滚动升级指引](https://github.com/cdkcyxws/runrill/blob/main/docs/operations.md)。如果软件源暂时只有预发行版，可用 `python -m pip install runrill==0.1.0rc2` 体验下方示例。

将下方代码保存为 `demo.py`，运行 `python demo.py`。默认使用 `127.0.0.1:6379` 的专用测试 Redis，可用 `RUNRILL_REDIS_URL` 指定其他单机测试地址。从源码运行可参考 [examples/quickstart.py](https://github.com/cdkcyxws/runrill/blob/main/examples/quickstart.py)。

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

程序逐行输出 `25%`、`100%`、`42`。处理函数通过 `ctx.update_progress()` 主动上报两次进度，达到 `100%` 后仍可能失败。请以 `job.result()` 为准，确认成功并获取返回值。首个位置参数标注 `TaskContext` 时会自动注入上下文。普通任务可以省略上下文。请把 CPU 密集处理放到独立执行环境，以免阻塞事件循环和心跳。

## 把生产者和 Worker 拆成不同进程

[examples/jobs.py](https://github.com/cdkcyxws/runrill/blob/main/examples/jobs.py) 提供了应用和调度器。在一个终端启动 Worker，在另一个终端运行生产者。按需在第三个终端启动定时调度器。将 `EXAMPLES_DIR` 替换为 examples 目录的绝对路径，各进程使用相同的 Redis 配置。

```text
uv run runrill worker jobs:app --app-dir EXAMPLES_DIR --processes 2 --concurrency 8
uv run python examples/jobs.py
uv run runrill scheduler jobs:scheduler --app-dir EXAMPLES_DIR
```

只导入本机可信模块。Redis 消息只能选择已注册任务，无法指定要导入的函数路径。

## 投递、取消和结果

- 从 `runrill` 导入 `EnqueueOptions`，用 `await app.enqueue("total", args=[[10, 20, 12]], options=EnqueueOptions(idempotency_key="batch-42", delay=5))` 单独传递控制选项。相对延迟 delay 以秒为单位，绝对时间 run_at 必须带时区，二者互斥。到期以 Redis 时间为准。
- 同一队列在保留期内用相同幂等键、参数和调度时间重复提交会得到原任务。不同请求使用同一键会抛出 `IdempotencyConflict`。过期后可以复用键。业务侧应使用持久的幂等标识。
- 通过 `app.get_job(job_id)` 恢复句柄，异步调用 `status()`、`history()`、`progress()` 或 `result(timeout=...)`。等待超时不取消任务。执行超时由装饰器设置。若 `max_retries=2`，处理函数失败或超时后最多再执行两次，退避时间逐次翻倍，上限 86400 秒。
- `await job.cancel()` 立即取消排队和待调度任务，运行中则持久化取消请求。业务协程可检查 `ctx.cancelled`，已经发生的副作用无法撤回。获取结果时，取消抛出 `JobCancelled`，失败抛出 `JobFailed`，任务不存在或已过期抛出 `JobNotFound`。
- 用 `job.watch(after=revision)` 从已消费的版本继续。进度范围为 0–100，阶段和消息最长分别为 64 和 256 个字符。每个任务保留最近 100 个进度事件和 100 次已结束的执行记录。游标落后于保留窗口时回到最新快照。
- 参数和结果必须是 JSON 值，对象键为字符串，数值必须有限。请求整体和结果分别限制为 256 KiB。请勿将凭据写入参数、结果或进度。

## 定时任务

先注册任务，再从 `runrill` 导入 `Scheduler`。用 `scheduler = Scheduler(app)` 创建调度器，调用 `scheduler.add("hourly", "total", args=[[10, 20, 12]], cron="0 * * * *")` 在每个 UTC 整点投递。固定间隔可改用 `interval=60`，单位为秒。调度器和 Worker 需同时运行，调度器通过 `await scheduler.run()` 启动，调用 `scheduler.stop()` 停止。

多实例须使用相同的调度定义。稳定 ID 绑定任务、参数和时间配置，修改配置时需更换 ID 并停用旧配置。首次运行从下一个触发时刻开始。错过多次时合并补一次。默认 `overlap="skip"` 在上次任务未结束时跳过本次触发，设置 `"allow"` 可允许重叠。

cron 仅使用 UTC，避免本地夏令时歧义。五个字段依次为分、时、日、月、星期，周日为 0。每项支持 `*`、单个整数及从字段起点开始的 `*/n`，日和星期至少有一项为 `*`。不支持范围、列表及英文星期名。

## 投递语义与兼容范围

在 Redis 数据保留的前提下，队列采用至少一次投递。进程中断可能使任务实际执行多次，租约可以阻止失效 Worker 覆盖队列状态。外部服务仍需使用业务幂等或条件写入。异步复制、键淘汰与持久化回滚可能造成已确认数据丢失，整个数据集丢失后需业务侧独立恢复。

兼容性测试覆盖 CPython 3.11–3.15、redis-py 8.1.0/8.2.0、Redis 7.2.17/8.12.2 及单机、Sentinel、Cluster 三种拓扑。另实测 Redis 7.4.12。各组合覆盖的场景不同。权限、故障边界、数据保留、停机和死信重投见[部署和运维](https://github.com/cdkcyxws/runrill/blob/main/docs/operations.md)。

采用 [Apache-2.0](https://github.com/cdkcyxws/runrill/blob/main/LICENSE) 许可证。
