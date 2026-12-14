# 运行测试

测试环境必须独占。使用本机 Docker 和 uv，确保回环端口 16379–16381、26380–26382、17300–17305 空闲。容器只用于临时数据。以下为 PowerShell 示例。

```powershell
uv sync --locked
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run --locked python tests/readme_cases.py
uv build --no-sources
uv run python tests/package_check.py
uv run python tests/lab.py up --image redis:7.2.17-alpine
$env:RUNRILL_LAB = '1'
uv run pytest -q
uv run python tests/matrix.py
uv run python tests/release_smoke.py
uv run python tests/load.py --count 256
uv run python tests/disruption.py
uv run python tests/failover.py all
uv run python tests/migration.py
uv run python tests/lab.py status
uv run python tests/lab.py down
```

- 发行检查从 wheel 的 METADATA 和源码包中核对实际发布的项目描述及中英文 README。文档和示例使用指向公开仓库 main 的 GitHub HTTPS 文件链接。新增目标需与源码包文件清单一致。Markdown 解析器仅在开发和发行检查中使用。
- 先检查 Docker 上下文及容器归属。环境内一个容器分别启动单机、主从与三个 Sentinel、三主三副本 Cluster。故障用例会修改隔离实例的内存上限、清空脚本缓存、终止进程、重启 AOF 节点或迁移槽位。仅按顺序运行，禁止连接业务环境。结束后用 down 销毁临时容器、卷与网络。
- 替换镜像为 `redis:8.12.2-alpine` 后可重跑同样的流程。缺少 RUNRILL_LAB 环境变量时，普通 pytest 将跳过集成测试。matrix.py 自行设置该标志，用 dist 中唯一的 wheel 在独立解释器环境执行。
- 默认兼容矩阵对 CPython 3.11–3.15 分别组合 redis-py 8.1.0 和 8.2.0。3.11/8.1.0、3.14/8.2.0、3.15/8.2.0 执行完整测试，其他组合验证三拓扑闭环、客户端、状态及进度。用 `--full` 可对全部组合执行完整测试。
- 压力用例按每任务 1 KiB、单分区、12 并发观察积压与释放，检查容量拒绝、结果、消费组和异步任务。stream_bytes 仅统计就绪流，python_peak_delta 为 tracemalloc 记录的进程内 Python 分配峰值增量。排空时间包括执行和确认。结果取决于机器、网络和持久化配置。
