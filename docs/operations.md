# 部署和运维

## 隔离与连接

使用专用 Redis 主库和 `noeviction`。按峰值估计每个任务的请求、结果、历史和进度数据量，预留复制和 AOF 重写空间。默认每分区最多 100000 个未结束任务，达到上限时投递抛出 `QueueFull`。该上限不能代替 Redis 容量监控。默认终态保留 86400 秒，过期查询抛出 `JobNotFound`。活跃任务不会因保留时间过期。

```python
from runrill import Runrill

single = Runrill("redis://localhost:6379/0")
sentinel = Runrill(
    sentinels=[("sentinel-a", 26379), ("sentinel-b", 26379), ("sentinel-c", 26379)],
    service_name="jobs",
)
cluster = Runrill("redis://cluster-seed:6379/0", cluster=True)
```

- 单机 URL 指向可写主节点。Sentinel 从服务名发现主节点，URL 的数据库、认证和 TLS 仍用于数据节点，发现节点通过 `sentinel_options` 单独配置。Cluster 只允许 DB 0，应用必须能连接拓扑公布的所有地址。
- 通过密钥管理服务或环境变量传入连接参数。数据节点使用 `rediss://`，通过 `redis_options` 配置可信 CA 和客户端证书。启用 Sentinel TLS 时为 `sentinel_options` 单独配置 `ssl=True` 和相应证书。保留证书和主机名校验。按同时执行的 Redis 命令数及峰值心跳配置连接预算，默认连接超时 3 秒、命令超时 5 秒、池上限 64，Cluster 按节点计算。
- 可以传入 `client=` 借用已配置的 redis.asyncio 客户端，使用 `protocol=2`、UTF-8、字节响应、主节点读取。应用仅关闭自己创建的连接。每个进程各建应用和事件循环。停止 Worker 和 Scheduler 后再关闭应用。
- 同一逻辑队列的 namespace、queue、partitions、保留时长和积压上限必须一致。名称限 1–64 位 ASCII 字母、数字、下划线、短横线。配置写入后不可在线改变分区数。迁移时先停写、排空延迟和运行任务、保存对账信息，再切到新命名空间并验证。不得删除配置键强行迁移。

## Redis 权限

仅可信进程可访问队列。按用户分配专用 ACL 和键前缀，例如 `~rr:{reports|default|*}:*`。生产者和 Worker 使用相同的状态脚本。以下为单机任务闭环使用的命令，按拓扑和调用场景核对权限。

```text
PING EVAL TIME TYPE GET SET EXISTS HGET HSET HMGET HDEL HINCRBY
XGROUP CREATE / DELCONSUMER, XREADGROUP XACK XADD XDEL XLEN XPENDING XRANGE
ZADD ZCARD ZRANGEBYSCORE ZREVRANGEBYSCORE ZREM RPUSH LTRIM LRANGE PEXPIRE
```

`0.1.0rc2` 的 Worker 还需要 `XAUTOCLAIM`。`0.1.0` 的 Worker 使用 `XPENDING` 和 `XRANGE` 扫描待恢复消息。滚动升级期间及仍需回退到旧版时，保留 `XAUTOCLAIM` 权限。Sentinel 发现和 Cluster 节点发现需要额外命令。使用非零库还需 `SELECT`。部署前在隔离环境验证完整权限，避免脚本执行到中途才因命令权限不足而失败。按命名空间隔离业务，应用自己负责用户鉴权。不要允许非受信任用户写入 Redis、运行本地配置或调用重投命令。任务参数、返回值和进度会以明文 JSON 存储，避免包含凭据和个人信息。应用自写日志也需脱敏。

## 类型与注册

普通任务的提交签名保留业务参数。首个位置参数标注 `TaskContext` 时，框架自动注入上下文，调用方省略该参数。若首参是 `object` 或 `Any` 等宽泛类型，建议显式传 `@app.task(context=False)` 避免静态检查器将其推导成上下文。使用字符串化的类型别名时请显式指定 `context=True`。注册器不会执行注解字符串。

## 命令行与停机

安装应用模块或用 `--app-dir` 指定受信任的绝对路径。以下命令假定模块 `jobs` 导出应用 `app` 和定时调度器 `scheduler`。模块导入只应创建配置和注册任务，避免顶层启动进程。命令行中不传 Redis 口令。

```text
runrill worker jobs:app --processes 2 --concurrency 20 --lease 30 --shutdown-timeout 10
runrill scheduler jobs:scheduler
runrill status jobs:app JOB_ID
runrill dead jobs:app --partition 0 --limit 20 --offset 0
runrill redrive jobs:app JOB_ID --idempotency-key UNIQUE_REQUEST_ID --confirm
```

每进程有独立并发上限。先降低上游投递，再发停止信号。无交互终端时可指定 `--stop-file`，在受控目录创建该文件请求停止，重启前移走该文件。嵌入进程中调用 `worker.stop()` 后等待 `worker.run()` 返回，最后 `await app.aclose()`。停止领取后默认等待 10 秒，在途协程需及时响应取消。CPU 密集处理交给独立执行环境。吞掉 CancelledError 或阻塞事件循环会拖延超时、心跳和停机，必要时由进程管理器终止，未确认任务等待租约过期后恢复。

## 滚动升级与回退

保持 Redis 地址、队列配置和任务签名兼容。先在隔离队列验证两个版本的投递、结果、重试和恢复。启动接手的 Worker，验证一个完整任务后请求旧 Worker 停机，确认进程退出再移除实例。逐组替换，回退时用同样的顺序重新部署旧版。依赖旧处理函数的任务尚未排空时，继续部署相应注册，包括延迟任务和等待重试的任务。

`0.1.0rc2` 的 Worker 停机时，刚读走但尚未领取的消息可能留在待确认列表中。接手者须等到该消息达到恢复所需的空闲时间。默认设置下可能约为 30 秒，实际还受轮询和负载影响。`0.1.0` 在确认停机的交接过程中重新投递未开工的消息，运行中的任务仍受租约保护。`0.1.0` 仅在记录了退出且待确认数为零时清理对应消费者。进程崩溃仍可能需要等待租约恢复。待确认记录存在时请勿手动删除消费者。

配置、数据格式或任务签名不兼容时，暂停投递和周期调度、排空需迁移的任务，再切换到新命名空间。保留旧命名空间供查询和对账。参阅[生产部署指南](https://github.com/cdkcyxws/runrill/wiki/Deployment-zh)。

## 恢复与对账

- 监控分区队列长度、最早到期时间、消费组 pending、过期租约、死信、Redis 内存和复制延迟。判断任务是否卡住前，对照待确认消息与有效租约。消费者记录可能在进程退出后仍然存在。执行中租约过期后可恢复三次，仍然过期则进入死信。业务重试另按 `max_retries` 限制，指数退避最长 86400 秒。
- 手动重投前核实业务副作用和失败原因。仅重投失败任务，使用全新幂等键，重复同一重投请求可复用该键。旧任务仍可查询，新任务通过 `parent_id()` 关联原任务。按每个分区分页读取死信，无跨分区事务。错误只保存类别码。记录保留期结束前完成对账。
- Redis 写入响应丢失时首先用同一业务幂等键及相同请求重投或查询。无幂等键的重复投递可能生成多个任务。外部支付、消息、文件写入等必须在业务端按业务 ID 去重，必要时使用条件更新或事务 Outbox。
- 单分区 Lua 提供串行状态变更，脚本运行错误不会自动回滚。不要直接修改任务键、盲目裁剪 Stream 或清理 pending。出现异常索引、键类型冲突或内存写入失败时，先停写并保留现场，检查配置、ACL 和内存，再从业务侧与 Redis 状态对账。人为损坏索引可能遗留失联的幂等记录，无法确定归属时需人工核对。
- 根据允许的数据损失窗口选择 AOF、fsync 和备份策略并演练恢复。异步复制或持久化回滚可能丢失已确认写入，也可能使旧租约再次可见。WAIT 不能消除该风险。Redis 数据整体丢失需业务侧独立恢复。
