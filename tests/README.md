# 运行测试

测试环境必须独占。使用本机 Docker 和 uv，确保回环端口 16379–16381、26380–26382、17300–17305 空闲。容器只用于临时数据。以下为 PowerShell 示例。

```powershell
uv sync --locked
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run --locked --only-group readme python tests/readme_cases.py
$version = uv run --locked python -c 'import tomllib; from pathlib import Path; print(tomllib.loads(Path("pyproject.toml").read_text(encoding="utf-8"))["project"]["version"])'
$artifacts = Join-Path 'dist' $version
uv build --no-sources --out-dir $artifacts
uv run --locked --only-group readme python tests/package_check.py $artifacts
uv run python tests/lab.py up --image redis:7.2.17-alpine
$env:RUNRILL_LAB = '1'
uv run pytest -q
uv run --locked python tests/doc_examples.py
uv run python tests/matrix.py --artifact-dir $artifacts --expected-version $version
uv run python tests/release_smoke.py --artifact-dir $artifacts --expected-version $version
uv run python tests/load.py --count 256
uv run python tests/disruption.py
uv run python tests/failover.py all
uv run python tests/migration.py
uv run python tests/lab.py status
uv run python tests/lab.py down
```

- 发行检查从 wheel 的 METADATA 和源码包中核对实际发布的项目描述及中英文 README。链接白名单包含公开仓库 main 上的随包文件、两种语言的 Wiki 首页和固定版本的 PyPI 发布页。新增随包文件链接需与源码包文件清单一致。Markdown 解析器仅在开发和发行检查中使用。
- 先检查 Docker 上下文及容器归属。环境内一个容器分别启动单机、主从与三个 Sentinel、三主三副本 Cluster。故障用例会修改隔离实例的内存上限、清空脚本缓存、终止进程、重启 AOF 节点或迁移槽位。仅按顺序运行，禁止连接业务环境。结束后用 down 销毁临时容器、卷与网络。
- 替换镜像为 `redis:8.12.2-alpine` 后可重跑同样的流程。缺少 `RUNRILL_LAB=1` 时，普通 pytest 将跳过集成测试，矩阵会自行设置该标志。示例脚本默认验证两种语言的 README，可添加 `--wiki ../runrill.wiki` 验证 Wiki 教程，或用 `--python PATH` 指定已安装发行包的独立解释器。
- 矩阵和发行烟测默认从 `dist` 选择与 `pyproject.toml` 版本完全一致的工件。指定 `--artifact-dir` 和 `--expected-version` 可重复验证指定工件，发版烟测还会核对工件与当前源码一致。同一目录只接受期望版本的标准 wheel 和 sdist 文件名，混放其他版本或名称无效的 Runrill 包会报错。脚本会验证目录内 `SHA256SUMS` 的对应条目，并记录实际安装版本、导入路径、工件路径和 SHA-256。CI 的临时构建目录可以没有清单，脚本会在运行前后核对实际摘要。
- 默认兼容矩阵对 CPython 3.11–3.15 分别组合 redis-py 8.1.0 和 8.2.0。3.11/8.1.0、3.14/8.2.0、3.15/8.2.0 执行完整测试，其他组合验证三拓扑闭环、客户端连接与回归、状态、进度和消费组轮转。用 `--full` 可对全部组合执行完整测试。
- 压力用例按每任务 1 KiB、单分区、12 并发观察积压与释放，检查容量拒绝、结果、消费组和异步任务。stream_bytes 仅统计就绪流，python_peak_delta 为 tracemalloc 记录的进程内 Python 分配峰值增量。排空时间包括执行和确认。结果取决于机器、网络和持久化配置。

## 滚动升级与回退

将已发行的 `0.1.0rc2` wheel 和 `SHA256SUMS` 放入 `dist/0.1.0rc2`，启动隔离实验环境，然后用上面的候选工件目录执行以下命令。也可用 `--old-artifact-dir` 指定基线目录。

```powershell
uv run python tests/rolling_upgrade.py --artifact-dir $artifacts --expected-version $version
```

两个独立的虚拟环境分别安装基线和候选。在 Standalone、Sentinel、Cluster 的独立命名空间里，两版 Worker 同时在线并持续接收短任务，随后交接延迟、重试和长任务，再回退到新启动的基线 Worker。脚本检查长任务续租、退出宽限耗尽和强制退出时的接手、跨版本幂等、进度与尝试历史，以及回退后保留的结果和空闲队列。强制退出仅作用于脚本启动的 Worker 进程。JSON 日志记录包版本和摘要、执行者进程、进度、尝试历史及消费组状态。

正常停机用例在两个方向分别暂停已经收到真实 `XREADGROUP` 响应的 Worker，确认 Redis 有待确认消息、任务仍排队且尝试次数为 0，再触发停机。rc2 退出后保留原待确认消息，接手方等待其达到 2 秒空闲阈值。候选版本退出时归还消息，rc2 可在阈值前开始执行。两种交接均在第 1 次尝试完成。日志记录 Redis 消息编号、待确认状态和从读取、请求停机到处理函数启动的耗时。

## 分区基准

```powershell
uv run --locked python tests/partition_bench.py --distribution even
uv run --locked python tests/partition_bench.py --distribution concentrated
```

脚本默认覆盖三种 Redis 拓扑和 4、32、64、128、256 个分区。`even` 将任务均匀分布到不同分区，`concentrated` 将任务集中在第 0 个分区。`--mode`、`--partitions` 和 `--case` 可缩小范围，也可分别重复传入多个值。

`cold` 测量预先入队的任务从 Worker 启动到处理函数开始的延迟，`load` 测量持续入队时从提交到处理函数开始的延迟。两者记录最小值、P50、P95、最大值、排空耗时和 Redis 命令量。`maintenance` 测量最后一个分区的调度到期延迟、过期租约接手延迟和空闲期间命令量。各场景还记录待确认消息、停机后的消费者数和剩余 asyncio 任务。

基准期间必须独占实验环境。命令量取自 Redis `INFO commandstats` 的前后差值，包括 Lua 内部调用和基准自身的观察命令，排除 `INFO`。Cluster 汇总各主节点的结果。其他客户端的命令也会进入统计，因此请在基准结束后再运行其他测试。
