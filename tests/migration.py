"""仅在独占的本机 tests/lab.py 实验环境运行：uv run python tests/migration.py。

选择一个全空槽，移动有结果、消费组和活跃租约的分区，再迁回原主节点。
"""

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from uuid import uuid4

import lab
from failover import HOST, checked_container, direct
from redis.asyncio import Redis
from redis.crc import key_slot
from redis.exceptions import AskError, MovedError, TryAgainError

from runrill import EnqueueOptions, Runrill, Status, Worker


def check_cluster(container: str) -> None:
    if checked_container() != container:
        raise RuntimeError("实验容器已变化")
    report = lab.docker(
        "exec", container, "redis-cli", "--cluster", "check", f"{HOST}:{lab.CLUSTER.start}"
    )
    if "[OK] All 16384 slots covered" not in report or "[ERR]" in report or "[WARNING]" in report:
        raise RuntimeError("Cluster 槽检查未通过")


async def primaries(container: str, stack: AsyncExitStack) -> dict[int, Redis]:
    nodes = {}
    for port in lab.CLUSTER:
        node = await stack.enter_async_context(direct(port))
        expected = await asyncio.to_thread(
            lab.docker, "exec", container, "redis-cli", "-p", str(port), "CLUSTER", "MYID"
        )
        if expected != await node.cluster("myid"):
            raise RuntimeError("容器内外的 Cluster 节点身份不匹配")
        if (await node.info("replication"))["role"] == "master":
            nodes[port] = node
    if len(nodes) != 3:
        raise RuntimeError("需要三个主节点")
    return nodes


async def empty_slot(nodes: dict[int, Redis]) -> tuple[Runrill, int]:
    for _ in range(64):
        app = Runrill(
            f"redis://{HOST}:{lab.CLUSTER.start}", cluster=True, namespace=uuid4().hex, partitions=1
        )
        slot = key_slot(app.route.prefix(0).encode())
        if not any([await node.cluster("countkeysinslot", slot) for node in nodes.values()]):
            return app, slot
    raise RuntimeError("未选到空槽")


async def own_keys(node: Redis, slot: int, prefix: str) -> list[str]:
    keys: list[str] = await node.cluster("getkeysinslot", slot, 65)
    if len(keys) > 64 or any(not key.startswith(prefix) for key in keys):
        raise RuntimeError("槽中存在其他数据或键数超出预期")
    return keys


async def move(
    nodes: dict[int, Redis],
    slot: int,
    prefix: str,
    source: int,
    target: int,
    probe: Callable[[], Awaitable[None]] | None = None,
) -> None:
    src, dst = nodes[source], nodes[target]
    src_id, dst_id = await src.cluster("myid"), await dst.cluster("myid")
    if not await own_keys(src, slot, prefix) or await own_keys(dst, slot, prefix):
        raise RuntimeError("源或目标节点键分布异常")
    await dst.cluster("setslot", slot, "IMPORTING", src_id)
    try:
        await src.cluster("setslot", slot, "MIGRATING", dst_id)
    except BaseException:
        await dst.cluster("setslot", slot, "STABLE")
        raise
    try:
        if probe:
            await probe()
    finally:
        # 探测失败也先完成当前搬迁，避免数据分散在两个节点。
        keys = await own_keys(src, slot, prefix)
        if keys:
            await src.migrate(HOST, target, keys, 0, 1500)
        if await src.cluster("countkeysinslot", slot):
            raise RuntimeError("仍有未迁移键")
        await dst.cluster("setslot", slot, "NODE", dst_id)
        for port, node in nodes.items():
            if port != target:
                await node.cluster("setslot", slot, "NODE", dst_id)


async def redirect(node: Redis, key: str, slot: int, target: int, expected: type[AskError]) -> None:
    try:
        await node.hget(key, "status")
    except AskError as exc:
        # MovedError 继承 AskError，必须检查精确类型和目标。
        if type(exc) is expected and exc.slot_id == slot and exc.node_addr == (HOST, target):
            print(f"{expected.__name__} {slot} → {target}")
            return
        raise
    raise RuntimeError("未出现预期的真实重定向")


async def exercise(nodes: dict[int, Redis], app: Runrill, slot: int) -> None:
    prefix = app.route.prefix(0)
    db = await app._db()
    source = db.get_node_from_key(prefix).port
    target = next(p for p in nodes if p != source)
    src = nodes[source]
    print(f"Redis {(await src.info('server'))['redis_version']}，槽 {slot}，{source} → {target}")
    started, release = asyncio.Event(), asyncio.Event()

    @app.task()
    async def double(value: int) -> int:
        if value == 22:
            started.set()
            await release.wait()
        return 2 * value

    worker = Worker(app, concurrency=1)
    running = asyncio.create_task(worker.run())
    options = EnqueueOptions("during-move")
    pending = None
    try:
        before = await double.enqueue(21)
        if await before.result(timeout=8) != 42:
            raise RuntimeError("迁移前任务异常")
        active = await double.enqueue(22)
        await asyncio.wait_for(started.wait(), 8)
        key = app._keys(before.id)[1]

        async def probe() -> None:
            nonlocal pending
            await src.migrate(HOST, target, [key], 0, 1500)
            await redirect(src, key, slot, target, AskError)
            if await before.result(timeout=5) != 42 or await active.status() != Status.RUNNING:
                raise RuntimeError("迁移期无法读取两端的任务")
            try:
                await src.mget([key, prefix + "config"])
            except TryAgainError:
                print("TRYAGAIN 同槽键暂时分布在两个节点")
            else:
                raise RuntimeError("未观察到迁移期的多键保护")
            pending = asyncio.create_task(app.enqueue("double", [23], options=options))
            await asyncio.sleep(0.05)

        await move(nodes, slot, prefix, source, target, probe)
        await redirect(src, key, slot, target, MovedError)
        release.set()
        if pending is None:
            raise RuntimeError("缺少迁移中的投递")
        during = await asyncio.wait_for(pending, 10)
        if await app.enqueue("double", [23], options=options) != during:
            raise RuntimeError("投递幂等索引丢失")
        after = await double.enqueue(24)
        for job, expected in ((before, 42), (active, 44), (during, 46), (after, 48)):
            if await job.result(timeout=10) != expected or len(await job.history()) != 1:
                raise RuntimeError("状态或历史不一致")
        if running.done() or (await db.xpending(prefix + "ready", "workers"))["pending"]:
            raise RuntimeError("Worker 退出或存在未确认消息")
        print("同一应用和 Worker 完成迁移前、进行中与迁移后任务，幂等和 ACK 正常")
    finally:
        release.set()
        worker.stop()
        if pending:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
        try:
            await asyncio.wait_for(running, 15)
        finally:
            if await nodes[target].cluster("countkeysinslot", slot):
                await move(nodes, slot, prefix, target, source)
            keys = await own_keys(src, slot, prefix)
            if keys:
                await src.delete(*keys)
            if any([await node.cluster("countkeysinslot", slot) for node in nodes.values()]):
                raise RuntimeError("实验槽尚未恢复为空槽")


async def main() -> None:
    container = await asyncio.to_thread(checked_container)
    await asyncio.to_thread(check_cluster, container)
    async with AsyncExitStack() as stack:
        nodes = await primaries(container, stack)
        app, slot = await empty_slot(nodes)
        try:
            async with app, asyncio.timeout(90):
                await exercise(nodes, app, slot)
        finally:
            await asyncio.to_thread(check_cluster, container)
    print("已迁回原主节点，集群健康检查通过")


if __name__ == "__main__":
    asyncio.run(main())
