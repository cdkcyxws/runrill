"""独占本机实验容器的单机节点，执行拒写、响应丢失和 AOF 重启验证。

先用 tests/lab.py 建立实验环境，停止其他对单机的访问，再单独运行
uv run --locked python tests/disruption.py。禁止指向业务 Redis。
"""

import asyncio
import platform
import time
from contextlib import asynccontextmanager
from uuid import uuid4

import lab
import redis
from failover import HOST, checked_container
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import BusyLoadingError, NoScriptError, OutOfMemoryError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from runrill import EnqueueOptions, Runrill, Status, TaskContext, Worker, _scripts

PORT = lab.STANDALONE
CONFIG = f"/tmp/{PORT}/redis.conf"


def client(timeout: float = 5) -> Redis:
    return Redis(
        host=HOST,
        port=PORT,
        single_connection_client=True,
        protocol=2,
        socket_timeout=timeout,
        socket_connect_timeout=1,
        retry=Retry(NoBackoff(), 0),
    )


def verify_process(container: str, run_id: str) -> None:
    if checked_container() != container:
        raise RuntimeError("实验容器已变化")
    report = lab.docker("exec", container, "redis-cli", "-p", str(PORT), "--raw", "INFO", "server")
    fields = dict(line.split(":", 1) for line in report.splitlines() if ":" in line)
    if (
        fields.get("run_id") != run_id
        or fields.get("config_file") != CONFIG
        or fields.get("redis_mode") != "standalone"
    ):
        raise RuntimeError("单机节点身份或配置路径不匹配")


async def verify(container: str, node: Redis) -> str:
    info = await node.info("server")
    await asyncio.to_thread(verify_process, container, info["run_id"])
    if (await node.info("persistence"))["aof_enabled"] != 1:
        raise RuntimeError("单机未开启 AOF")
    return info["run_id"]


@asynccontextmanager
async def lost_reply(connection: Redis):
    # 此独占连接直接发给 Redis。SKIP 本身以及下一条命令均无响应。
    await connection.connection.send_command("CLIENT", "REPLY", "SKIP")
    try:
        yield
    except RedisTimeoutError:
        return
    raise AssertionError("客户端未观测到预期的响应超时")


async def check_limits(container: str, node: Redis, app: Runrill) -> None:
    await verify(container, node)
    conf = await node.config_get("maxmemory", "maxmemory-policy")
    if conf["maxmemory-policy"] != "noeviction":
        raise RuntimeError("仅在 noeviction 实验实例中测试内存不足")
    prefix = app.route.prefix(0)
    before = {key async for key in node.scan_iter(match=prefix + "*")}
    try:
        await node.config_set("maxmemory", 1)
        try:
            await app.enqueue("double", [21], options=EnqueueOptions("request"))
        except OutOfMemoryError:
            pass
        else:
            raise AssertionError("内存耗尽时投递没有明确失败")
    finally:
        await node.config_set("maxmemory", conf["maxmemory"])
    assert await node.config_get("maxmemory", "maxmemory-policy") == conf
    assert before == {key async for key in node.scan_iter(match=prefix + "*")}
    assert await node.xlen(prefix + "ready") == await node.zcard(prefix + "scheduled") == 0
    print("noeviction 拒写，未残留任务、消息或幂等记录，内存配置已恢复")


async def check_commits(container: str, node: Redis) -> None:
    async with client(0.4) as db, Runrill(client=db, namespace=uuid4().hex, partitions=1) as app:

        @app.task()
        async def double(n: int) -> int:
            return n * 2

        await check_limits(container, node, app)
        await verify(container, node)
        sha = await node.script_load(_scripts.ENQUEUE)
        assert await node.script_exists(sha) == [True]
        await node.script_flush("SYNC")
        try:
            await node.evalsha(sha, 0)
        except NoScriptError:
            print("清空脚本缓存后 EVALSHA 返回 NOSCRIPT，后续执行库的原生 EVAL 路径")
        else:
            raise AssertionError("脚本缓存未清空")

        options = EnqueueOptions("request")
        async with lost_reply(db):
            await app.enqueue("double", [21], options=options)
        stream = app.route.prefix(0) + "ready"
        [(mid, message)] = await node.xrange(stream)
        job = await app.enqueue("double", [21], options=options)
        assert job.id.encode() == message[b"id"] and await node.xlen(stream) == 1
        assert await job.status() == Status.QUEUED
        print("投递响应超时，独立连接已读到消息，原客户端同键重投复用唯一任务")

        # 按原生协议领取后让完成脚本的响应丢失，精确重发同一次提交。
        rows = await db.xreadgroup("workers", "first", {stream: ">"}, count=1)
        assert rows[0][1] == [(mid, message)]
        keys = await app._transition_keys(job.id)
        claim = [job.id, mid, message[b"gen"], "first", uuid4().hex]
        _, _, fence, attempt = await db.eval(
            _scripts.CLAIM, len(keys), *keys, *claim, 5000, app._ttl
        )
        assert attempt == 1 and (await node.xpending(stream, "workers"))["pending"] == 1
        result = await double.fn(21)
        args = [*keys, *claim, fence, "succeeded", str(result), app._ttl, 0, 1000]
        async with lost_reply(db):
            await db.eval(_scripts.FINISH, len(keys), *args)
        assert await node.hmget(keys[1], "status", "result") == [b"succeeded", b"42"]
        assert (await node.xpending(stream, "workers"))["pending"] == 0
        assert await node.xlen(stream) == 0
        assert await db.eval(_scripts.FINISH, len(keys), *args) == 0
        assert await db.xack(stream, "workers", mid) == 0
        assert await job.result(timeout=5) == 42 and len(await job.history()) == 1
        print("完成响应超时，独立连接确认终态及 ACK；重复 FINISH 与 XACK 均返回 0")


async def restart(container: str, node: Redis) -> None:
    old = await verify(container, node)
    start = time.monotonic()
    # 仅终止已核验的专用进程。NOSAVE 禁止本次关机另存 RDB，重启读取 AOF。
    await asyncio.to_thread(
        lab.docker, "exec", container, "redis-cli", "-p", str(PORT), "SHUTDOWN", "NOSAVE"
    )
    try:
        try:
            await node.ping()
        except (RedisConnectionError, RedisTimeoutError):
            await asyncio.sleep(0.6)
        else:
            raise AssertionError("未观察到 Redis 断开连接")
    finally:
        if await asyncio.to_thread(checked_container) != container:
            raise RuntimeError("实验容器已变化，不能恢复节点")
        await asyncio.to_thread(lab.docker, "exec", container, "redis-server", CONFIG)
    async with asyncio.timeout(20):
        while True:
            try:
                await node.ping()
                break
            except (RedisConnectionError, RedisTimeoutError, BusyLoadingError):
                await asyncio.sleep(0.1)
    assert (await node.info("server"))["run_id"] != old
    print(f"单机已断连并以原配置重启，run_id 变化，耗时 {time.monotonic() - start:.2f} 秒")
    await verify(container, node)


async def check_restart(container: str, node: Redis) -> None:
    started, release = asyncio.Event(), asyncio.Event()
    async with Runrill(f"redis://{HOST}:{PORT}", namespace=uuid4().hex, partitions=1) as app:

        @app.task()
        async def echo(ctx: TaskContext, value: int) -> int:
            if value == 2:
                started.set()
                await release.wait()
            return value

        worker = Worker(app, concurrency=1, lease=30)
        runner = asyncio.create_task(worker.run())
        waiter = None
        try:
            done = await echo.enqueue(1)
            assert await done.result(timeout=5) == 1
            active = await echo.enqueue(2)
            await asyncio.wait_for(started.wait(), 5)
            options = EnqueueOptions("scheduled", delay=0.3)
            later = await app.enqueue("echo", [3], options=options)
            assert await later.status() == Status.SCHEDULED
            waiter = asyncio.create_task(later.result(timeout=40))
            marker = app.route.prefix(0) + "aof-check"
            await node.set(marker, "ok", ex=120)
            assert (await node.waitaof(1, 0, 3000))[0] == 1
            await restart(container, node)
            assert await node.get(marker) == b"ok"
            assert not waiter.done() and not runner.done()
            assert await done.result(timeout=5) == 1
            assert await active.status() == Status.RUNNING
            assert await app.enqueue("echo", [3], options=options) == later
            release.set()
            assert await active.result(timeout=5) == 2
            assert await asyncio.wait_for(waiter, 5) == 3
            assert await (await echo.enqueue(4)).result(timeout=5) == 4
            for job in (done, active, later):
                assert len(await job.history()) == 1
            stream = app.route.prefix(0) + "ready"
            assert (await node.xpending(stream, "workers"))["pending"] == 0
            print("AOF 保留终态、在途和待调度任务，原 Worker 与等待者恢复并完成新投递")
        finally:
            release.set()
            if waiter is not None:
                waiter.cancel()
                await asyncio.gather(waiter, return_exceptions=True)
            worker.stop()
            await asyncio.wait_for(runner, 15)


async def main() -> None:
    if not __debug__:
        raise RuntimeError("验证必须启用断言")
    container = await asyncio.to_thread(checked_container)
    async with client() as node:
        await verify(container, node)
        version = (await node.info("server"))["redis_version"]
        print(f"Python {platform.python_version()} redis-py {redis.__version__} Redis {version}")
        await check_commits(container, node)
        await check_restart(container, node)


if __name__ == "__main__":
    asyncio.run(main())
