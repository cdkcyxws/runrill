"""本机专用的三个 Redis 测试拓扑。运行 python tests/lab.py up、status 或 down。

每个实例有独立的数据目录 /tmp/<port> 和配置 redis.conf。容器内外端口一致，
因此 Sentinel 和 Cluster 返回的 127.0.0.1 地址可直接供宿主机使用。
仅在可信的本机 Docker 环境运行，down 会删除测试容器与其中所有数据。
"""

import argparse
import socket
import subprocess
import time

NAME = "runrill-test-lab"
LABEL = "org.runrill.test-lab=1"
STANDALONE = 16379
PRIMARY, REPLICA = 16380, 16381
SENTINELS = range(26380, 26383)
CLUSTER = range(17300, 17306)
PORTS = (STANDALONE, PRIMARY, REPLICA, *SENTINELS, *CLUSTER)


def docker(*args: str, data: str | None = None) -> str:
    return subprocess.run(
        ["docker", *args],
        input=data,
        check=True,
        timeout=120,
        encoding="utf-8",
        stdout=subprocess.PIPE,
    ).stdout.strip()


def owned(kind: str) -> str:
    flags = ["--all"] if kind == "container" else []
    return docker(
        kind,
        "ls",
        *flags,
        "--quiet",
        "--no-trunc",
        "--filter",
        f"name=^/{NAME}$" if flags else f"name=^{NAME}$",
        "--filter",
        f"label={LABEL}",
    )


def down() -> None:
    if container := owned("container"):
        docker("container", "rm", "--force", "--volumes", container)
    if network := owned("network"):
        docker("network", "rm", network)


def start_node(container: str, port: int, *, bus_guard: bool = False) -> None:
    config = f"""port {port}
bind 0.0.0.0
protected-mode no
daemonize yes
dir /tmp/{port}
pidfile /tmp/{port}/redis.pid
logfile /tmp/{port}/redis.log
"""
    flags = []
    if port in SENTINELS:
        flags.append("--sentinel")
        config += f"""sentinel announce-ip 127.0.0.1
sentinel announce-port {port}
sentinel monitor runrill 127.0.0.1 {PRIMARY} 2
sentinel down-after-milliseconds runrill 2000
sentinel failover-timeout runrill 10000
"""
    else:
        config += "appendonly yes\nrepl-diskless-sync-delay 0\n"
        if port == REPLICA:
            config += f"replicaof 127.0.0.1 {PRIMARY}\n"
        if port in CLUSTER:
            config += (
                "cluster-enabled yes\ncluster-announce-ip 127.0.0.1\ncluster-node-timeout 2000\n"
            )
            if bus_guard:
                # 总线仅供同容器内的节点通信，独立网络不发布总线端口。
                config += "cluster-bus-port-protected-mode no\n"
    docker(
        "exec",
        "-i",
        container,
        "sh",
        "-ec",
        'mkdir "$1"; cd "$1"; shift; cat >redis.conf; redis-server redis.conf "$@"',
        "sh",
        f"/tmp/{port}",
        *flags,
        data=config,
    )


def check(container: str) -> None:
    def cli(port: int, *args: str) -> str:
        return docker("exec", container, "redis-cli", "-p", str(port), "--raw", *args)

    for port in PORTS:
        with socket.create_connection(("127.0.0.1", port), timeout=2) as conn:
            conn.sendall(b"PING\r\n")
            with conn.makefile("rb") as reply:
                if reply.readline(64) != b"+PONG\r\n":
                    raise RuntimeError(f"端口 {port} 未响应 PING")
    for port in SENTINELS:
        info = cli(port, "info", "sentinel")
        if "status=ok" not in info or "slaves=1,sentinels=3" not in info:
            raise RuntimeError(info)
    roles = [cli(port, "info", "replication") for port in (PRIMARY, REPLICA, *CLUSTER)]
    for group in (roles[:2], roles[2:]):
        if sum("master_link_status:up" in node for node in group) != len(group) // 2:
            raise RuntimeError("副本尚未完成同步")
    info = cli(CLUSTER.start, "cluster", "info")
    if "cluster_state:ok" not in info or "cluster_slots_ok:16384" not in info:
        raise RuntimeError(info)
    print(cli(STANDALONE, "info", "server").splitlines()[1])
    print(
        f"127.0.0.1 单机 {STANDALONE}，Sentinel runrill {list(SENTINELS)}，Cluster {list(CLUSTER)}"
    )


def up(image: str) -> None:
    if owned("container") or owned("network"):
        raise SystemExit("实验环境已存在，请用 status 检查或用 down 清理后重建")
    docker("network", "create", "--label", LABEL, NAME)
    try:
        ports = [part for p in PORTS for part in ("-p", f"127.0.0.1:{p}:{p}")]
        container = docker(
            "run",
            "-d",
            "--init",
            "--user",
            "redis",
            "--name",
            NAME,
            "--label",
            LABEL,
            "--network",
            NAME,
            *ports,
            "--entrypoint",
            "sleep",
            image,
            "infinity",
        )
        start_node(container, STANDALONE)
        bus_guard = docker(
            "exec",
            container,
            "redis-cli",
            "-p",
            str(STANDALONE),
            "--raw",
            "CONFIG",
            "GET",
            "cluster-bus-port-protected-mode",
        ).startswith("cluster-bus-port-protected-mode")
        for port in PORTS[1:]:
            start_node(container, port, bus_guard=bus_guard)
        docker(
            "exec",
            container,
            "redis-cli",
            "--cluster",
            "create",
            *(f"127.0.0.1:{p}" for p in CLUSTER),
            "--cluster-replicas",
            "1",
            "--cluster-yes",
        )
        deadline = time.monotonic() + 30
        while True:
            try:
                check(container)
                return
            except (OSError, RuntimeError, subprocess.CalledProcessError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.5)
    except BaseException:
        down()
        raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("up", "status", "down"))
    parser.add_argument("--image", default="redis:7.4-alpine")
    args = parser.parse_args()
    if args.command == "up":
        up(args.image)
    elif args.command == "down":
        down()
    elif lab := owned("container"):
        check(lab)
    else:
        raise SystemExit("测试容器不存在")
