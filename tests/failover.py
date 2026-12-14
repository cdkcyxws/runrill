"""在专用实验容器内强制终止 Redis 主进程。仅在独占实验环境时单独运行。

uv run python tests/failover.py [sentinel|cluster|all]
"""

import argparse
import asyncio
import json
import os
import subprocess
import time
from uuid import uuid4

import lab
from redis.asyncio import Redis
from redis.exceptions import ClusterDownError, RedisClusterException
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from runrill import Job, Runrill, Status, Worker

HOST = "127.0.0.1"


def checked_container() -> str:
    endpoint = lab.docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    for address in (endpoint, os.environ.get("DOCKER_HOST", endpoint)):
        if not address.startswith(("unix:///", "npipe:////./pipe/")):
            raise RuntimeError("仅允许本机 Docker")
    container, network = lab.owned("container"), lab.owned("network")
    if not container or not network:
        raise RuntimeError("找不到带实验标签的容器和网络")
    info = json.loads(lab.docker("container", "inspect", container))[0]
    settings = info["NetworkSettings"]
    labels = info["Config"]["Labels"]
    name, value = lab.LABEL.split("=")
    expected = {f"{p}/tcp": [{"HostIp": HOST, "HostPort": str(p)}] for p in lab.PORTS}
    actual = {k: v for k, v in settings["Ports"].items() if v}
    if (
        info["Id"] != container
        or info["Name"] != "/" + lab.NAME
        or not info["State"]["Running"]
        or labels.get(name) != value
        or set(settings["Networks"]) != {lab.NAME}
        or settings["Networks"][lab.NAME]["NetworkID"] != network
        or actual != expected
    ):
        raise RuntimeError("实验容器身份或端口映射不符")
    return container


def kill_primary(container: str, port: int, run_id: str) -> None:
    if port not in (lab.PRIMARY, lab.REPLICA, *lab.CLUSTER) or checked_container() != container:
        raise RuntimeError("实验环境已变化")
    report = lab.docker("exec", container, "redis-cli", "-p", str(port), "--raw", "INFO", "server")
    info = dict(line.split(":", 1) for line in report.splitlines() if ":" in line)
    pid = int(info["process_id"])
    if pid <= 1 or info["run_id"] != run_id or info["config_file"] != f"/tmp/{port}/redis.conf":
        raise RuntimeError("宿主端口的实例与容器中的实验进程不匹配")
    lab.docker(
        "exec",
        container,
        "sh",
        "-ec",
        'test "$(cat "$1")" = "$2"; kill -9 "$2"',
        "sh",
        f"/tmp/{port}/redis.pid",
        str(pid),
    )


def recover(container: str, port: int) -> None:
    lab.docker("exec", container, "redis-server", f"/tmp/{port}/redis.conf")
    deadline = time.monotonic() + 60
    while True:
        try:
            lab.check(container)
            return
        except (RuntimeError, OSError, subprocess.CalledProcessError):
            if time.monotonic() >= deadline:
                raise
            time.sleep(1)


def direct(port: int) -> Redis:
    return Redis(
        host=HOST,
        port=port,
        protocol=2,
        decode_responses=True,
        single_connection_client=True,
        socket_timeout=2,
        socket_connect_timeout=2,
    )


async def pair(app: Runrill, key: str, cluster: bool) -> tuple[int, int]:
    if cluster:
        db = await app._db()
        primary = db.get_node_from_key(key).port
        replica = db.get_node_from_key(key, replica=True).port
        if primary in lab.CLUSTER and replica in lab.CLUSTER and primary != replica:
            return primary, replica
    else:
        for primary, replica in ((lab.PRIMARY, lab.REPLICA), (lab.REPLICA, lab.PRIMARY)):
            async with direct(primary) as node:
                if (await node.info("replication"))["role"] == "master":
                    return primary, replica
    raise RuntimeError("未定位到本机实验主从节点")


async def promoted(replica: Redis, port: int, cluster: bool) -> None:
    async with asyncio.timeout(45):
        while True:
            primary = (await replica.info("replication"))["role"] == "master"
            if primary and (
                not cluster or (await replica.cluster("info"))["cluster_state"] == "ok"
            ):
                break
            await asyncio.sleep(0.2)
        if not cluster:
            for sentinel in lab.SENTINELS:
                async with direct(sentinel) as node:
                    while True:
                        current = await node.sentinel_get_master_addr_by_name("runrill")
                        if current == (HOST, port):
                            break
                        await asyncio.sleep(0.2)


async def verify_previous(job: Job[int]) -> None:
    # 仅重试只读查询。新任务只投递一次，避免掩盖响应丢失。
    async with asyncio.timeout(20):
        while True:
            try:
                if await job.status() != Status.SUCCEEDED or await job.result() != 42:
                    raise RuntimeError("已复制的终态或结果丢失")
                return
            except (
                RedisConnectionError,
                RedisTimeoutError,
                ClusterDownError,
                RedisClusterException,
            ):
                await asyncio.sleep(0.2)


async def exercise(container: str, mode: str) -> None:
    cluster = mode == "cluster"
    if cluster:
        app = Runrill(
            f"redis://{HOST}:{lab.CLUSTER.start}", namespace=uuid4().hex, cluster=True, partitions=1
        )
    else:
        app = Runrill(
            sentinels=[(HOST, p) for p in lab.SENTINELS],
            service_name="runrill",
            namespace=uuid4().hex,
            partitions=1,
        )

    @app.task()
    async def double(value: int) -> int:
        return 2 * value

    async with app:
        worker = Worker(app)
        runner = asyncio.create_task(worker.run())
        try:
            before = await double.enqueue(21)
            if await before.result(timeout=10) != 42:
                raise RuntimeError("切换前任务失败")
            key = app.route.prefix(0) + "job:" + before.id
            primary, replica = await pair(app, key, cluster)
            async with direct(primary) as source, direct(replica) as target:
                run_id = (await source.info("server"))["run_id"]
                if (await target.info("replication")).get("master_port") != primary:
                    raise RuntimeError("复制关系不匹配")
                if cluster:
                    await target.readonly()
                async with asyncio.timeout(10):
                    while True:
                        if await target.hmget(key, ["status", "result"]) == ["succeeded", "42"]:
                            break
                        await asyncio.sleep(0.1)
                await asyncio.to_thread(kill_primary, container, primary, run_id)
                try:
                    start = time.monotonic()
                    await promoted(target, replica, cluster)
                    print(f"{mode} {primary} → {replica} 接管耗时 {time.monotonic() - start:.2f}s")
                    await verify_previous(before)
                    after = await double.enqueue(22)
                    if await after.result(timeout=15) != 44 or runner.done():
                        raise RuntimeError("切换后任务失败或 Worker 已退出")
                    print(f"{mode} 同一应用和 Worker 读取原结果并完成新任务")
                finally:
                    await asyncio.to_thread(recover, container, primary)
        finally:
            worker.stop()
            await asyncio.wait_for(runner, 15)


async def main(mode: str) -> None:
    container = await asyncio.to_thread(checked_container)
    await asyncio.to_thread(lab.check, container)
    for topology in ("sentinel", "cluster") if mode == "all" else (mode,):
        await exercise(container, topology)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", nargs="?", choices=("sentinel", "cluster", "all"), default="all")
    asyncio.run(main(parser.parse_args().mode))
