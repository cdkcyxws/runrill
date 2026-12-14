# Runrill

基于 Redis Streams 的 Python 原生异步任务队列。当前为开发版。

```python
import asyncio
from runrill import Runrill, Worker


async def main():
    async with Runrill("redis://127.0.0.1:6379/0") as app:

        @app.task()
        async def double(n: int) -> int:
            return n * 2

        worker = Worker(app)
        runner = asyncio.create_task(worker.run())
        try:
            job = await double.enqueue(21)
            print(await job.result(timeout=5))
        finally:
            worker.stop()
            await runner


asyncio.run(main())
```

开发使用 uv。运行 `uv sync --locked` 后用 `uv run python tests/lab.py up` 建立独立的本地 Docker 测试环境。设置环境变量 `RUNRILL_LAB=1`，执行 `uv run pytest`，结束后用 `uv run python tests/lab.py down` 销毁测试容器及数据。不要接入生产数据。

参阅[部署和运维](docs/operations.md)，了解多进程命令、停止信号、队列权限以及故障恢复边界。

采用 [Apache-2.0](LICENSE) 许可证。
