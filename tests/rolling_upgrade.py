"""用独立安装的两个版本验证真实 Redis 上的滚动升级与回退。"""

import argparse
import asyncio
import json
import os
import signal
import tempfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from uuid import uuid4

import lab
from failover import checked_container
from release_artifacts import (
    ROOT,
    add_artifact_arguments,
    install_wheel,
    isolated_env,
    select_artifact,
)
from rolling_peer import LEASE, RETRY_DELAY

BASELINE = "0.1.0rc2"
READ_LEASE = 2.0
MODES = {
    "standalone": {"url": f"redis://127.0.0.1:{lab.STANDALONE}"},
    "sentinel": {
        "sentinels": [("127.0.0.1", port) for port in lab.SENTINELS],
        "service_name": "runrill",
    },
    "cluster": {"url": f"redis://127.0.0.1:{lab.CLUSTER.start}", "cluster": True},
}


def require(valid: bool, message: str) -> None:
    if not valid:
        raise RuntimeError(message)


class Peer:
    def __init__(self, process: asyncio.subprocess.Process, version: str) -> None:
        self.process = process
        self.identity = {"pid": process.pid, "version": version}
        self.killed = False

    async def receive(self) -> Any:
        assert self.process.stdout is not None
        reply = await asyncio.wait_for(self.process.stdout.readline(), 26)
        require(bool(reply), f"Worker 进程提前退出：{self.identity}")
        return json.loads(reply)

    async def call(self, action: str, **params: Any) -> Any:
        assert self.process.stdin is not None
        message = json.dumps({"action": action, **params}).encode("utf-8")
        self.process.stdin.write(message + b"\n")
        await asyncio.wait_for(self.process.stdin.drain(), 5)
        return await self.receive()

    async def close(self) -> None:
        assert self.process.stdin is not None
        self.process.stdin.close()
        try:
            code = await asyncio.wait_for(self.process.wait(), 25)
        except TimeoutError:
            if self.process.returncode is None:
                self.process.kill()
            await asyncio.wait_for(self.process.wait(), 5)
            raise
        require((code != 0) == self.killed, f"Worker 进程退出异常：{self.identity}，退出码 {code}")

    async def kill(self) -> None:
        # Windows 的虚拟环境启动器与实际运行 Python 的进程使用不同的 PID。
        os.kill(self.identity["pid"], signal.SIGTERM if os.name == "nt" else signal.SIGKILL)
        self.killed = True
        await self.close()


@asynccontextmanager
async def launch(
    installation: tuple[Path, dict[str, str]],
    mode: str,
    namespace: str,
    env: dict[str, str],
    *,
    lease: float = LEASE,
) -> AsyncIterator[Peer]:
    python, evidence = installation
    process = await asyncio.create_subprocess_exec(
        python,
        "-I",
        "-X",
        "utf8",
        ROOT / "tests" / "rolling_peer.py",
        namespace,
        json.dumps(MODES[mode]),
        str(lease),
        cwd=python.parents[2],
        env=env,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
    )
    peer = Peer(process, evidence["runrill"])
    try:
        identity = await peer.receive()
        require(
            identity["version"] == evidence["runrill"]
            and Path(identity["executable"]) == Path(evidence["executable"])
            and Path(identity["import_path"]) == Path(evidence["import_path"])
            and type(identity["pid"]) is int
            and identity["pid"] > 0,
            f"Worker 进程身份不符：{identity}",
        )
        peer.identity["pid"] = identity["pid"]
        yield peer
    finally:
        await peer.close()


async def await_status(peer: Peer, job_id: str, status: str, *, percent: int) -> None:
    async with asyncio.timeout(10):
        while True:
            state = await peer.call("snapshot", job_id=job_id)
            update = state["progress"]
            if state["status"] == status and update and update["percent"] == percent:
                return
            if state["status"] in {"failed", "cancelled", "succeeded"}:
                raise RuntimeError(f"任务 {job_id} 提前结束：{state}")
            await asyncio.sleep(0.05)


async def completed(
    reader: Peer,
    job_id: str,
    executor: Peer,
    payload: str,
    updates: list[tuple[Peer, int, int]],
    *,
    first_failure: str = "handler_error",
) -> dict[str, Any]:
    record = await reader.call("completed", job_id=job_id)
    attempts = updates[-1][1]
    expected = {**executor.identity, "attempt": attempts, "payload": payload}
    require(record["result"] == expected, f"任务 {job_id} 执行者或结果不符：{record}")
    history = record["history"]
    require(
        [row["attempt"] for row in history] == list(range(1, attempts + 1))
        and [row["reason"] for row in history] == [first_failure] * (attempts - 1) + ["succeeded"]
        and all(row["finished"] >= row["started"] for row in history),
        f"任务 {job_id} 尝试历史不符：{history}",
    )
    require(
        [
            (row["revision"], row["message"], row["stage"], row["attempt"], row["percent"])
            for row in record["progress"]
        ]
        == [
            (i, peer.identity["version"], str(peer.identity["pid"]), attempt, percent)
            for i, (peer, attempt, percent) in enumerate(updates, 1)
        ],
        f"任务 {job_id} 进度历史不符：{record['progress']}",
    )
    state = await reader.call("snapshot", job_id=job_id)
    require(
        state == {"status": "succeeded", "progress": record["progress"][-1]},
        f"任务 {job_id} 终态或进度快照不符：{state}",
    )
    return record


async def empty_queue(peer: Peer) -> list[dict[str, Any]]:
    queue = await peer.call("queue")
    require(
        all(
            row["groups"] == ["workers"]
            and not any(row[key] for key in ("pending", "ready", "leases", "scheduled", "dead"))
            for row in queue
        ),
        f"队列残留消息或索引：{queue}",
    )
    return queue


async def handoff_unclaimed_read(
    mode: str,
    source: tuple[Path, dict[str, str]],
    target: tuple[Path, dict[str, str]],
    env: dict[str, str],
    *,
    wait_for_idle: bool,
) -> dict[str, Any]:
    namespace = uuid4().hex
    async with (
        launch(source, mode, namespace, env, lease=READ_LEASE) as outgoing,
        launch(target, mode, namespace, env, lease=READ_LEASE) as incoming,
    ):
        payload = "unclaimed-read"
        job_id = await outgoing.call("enqueue", task="short", payload=payload)
        await outgoing.call("pause_read", job_id=job_id)
        await outgoing.call("start")
        read = await outgoing.call("await_read")
        before = await incoming.call("delivery", job_id=job_id)
        pending = before["pending"]
        require(
            before["status"] == "queued"
            and before["generation"] == 1
            and before["attempt"] == 0
            and before["mid"] == read["mid"]
            and pending is not None
            and pending["consumer"] == read["owner"]
            and pending["deliveries"] == 1,
            f"未捕获已读未领取状态：{before}，XREADGROUP 返回：{read}",
        )
        await outgoing.call("stop")
        await outgoing.call("resume_read")
        await outgoing.call("drain")
        await outgoing.close()

        after = await incoming.call("delivery", job_id=job_id)
        require(
            after["status"] == "queued" and after["generation"] == 1 and after["attempt"] == 0,
            f"正常停机改变未领取任务的状态或尝试次数：{after}",
        )
        if wait_for_idle:
            require(
                after["mid"] == before["mid"]
                and after["pending"] is not None
                and after["pending"]["consumer"] == read["owner"],
                f"基线停机未保留原 PEL 条目：{after}",
            )
        else:
            require(
                after["mid"] != before["mid"] and after["pending"] is None,
                f"候选停机未立即归还未领取消息：{after}",
            )
        await incoming.call("start")
        record = await completed(incoming, job_id, incoming, payload, [(incoming, 1, 100)])
        started = record["history"][0]["started"]
        read_to_start = started - before["observed_ms"] + pending["idle_ms"]
        lease_ms = round(READ_LEASE * 1000)
        require(
            (read_to_start >= lease_ms) == wait_for_idle,
            f"已读未领取任务接手耗时不符：{read_to_start}ms，等待阈值 {lease_ms}ms",
        )
        return {
            "namespace": namespace,
            "outgoing": outgoing.identity,
            "incoming": incoming.identity,
            "delivery_before_stop": before,
            "delivery_after_stop": after,
            "handoff": "pending_idle_recovery" if wait_for_idle else "requeued_on_stop",
            "pending_idle_threshold_ms": lease_ms,
            "read_to_start_ms": read_to_start,
            "stop_request_to_start_ms": started - before["observed_ms"],
            "job": record,
            "queue": await empty_queue(incoming),
        }


async def handoff(outgoing: Peer, incoming: Peer, label: str, *, kill: bool) -> dict[str, Any]:
    long_id = await outgoing.call("enqueue", task="long", payload=label)
    await await_status(incoming, long_id, "running", percent=10)
    retry_id = await outgoing.call("enqueue", task="retry", payload=label)
    await await_status(incoming, retry_id, "retry_wait", percent=20)
    recovery_id = await outgoing.call("enqueue", task="recover", payload=label)
    await await_status(incoming, recovery_id, "running", percent=10)

    # 两个运行中任务占满交出方的并发位，两版 Worker 同时轮询时由接手方处理新投递。
    queue_args = {"task": "short", "payload": label, "key": f"{label}-short"}
    short_id = await outgoing.call("enqueue", **queue_args)
    delayed_id = await outgoing.call("enqueue", task="short", payload=label, delay=2)
    require(
        (await incoming.call("snapshot", job_id=short_id))["status"] == "queued", "短任务未入队"
    )
    require(
        (await incoming.call("snapshot", job_id=delayed_id))["status"] == "scheduled",
        "延迟任务未处于调度状态",
    )
    due = await incoming.call("due", job_id=delayed_id)
    require(await incoming.call("enqueue", **queue_args) == short_id, "跨版本幂等键未返回同一任务")
    require(
        await incoming.call("enqueue", **(queue_args | {"payload": "conflict"}))
        == {"conflict": True},
        "跨版本幂等冲突未被拒绝",
    )
    await incoming.call("start")
    before = await incoming.call("lease", job_id=long_id)
    short = await completed(outgoing, short_id, incoming, label, [(incoming, 1, 100)])
    pulse = []
    for sequence, producer in enumerate((outgoing, incoming, outgoing, incoming)):
        value = f"{label}-{sequence}"
        pulse_id = await producer.call("enqueue", task="short", payload=value)
        record = await completed(outgoing, pulse_id, incoming, value, [(incoming, 1, 100)])
        pulse.append({"producer": producer.identity, **record})
        await asyncio.sleep(LEASE / 2)
    await await_status(incoming, long_id, "running", percent=10)
    after = await incoming.call("lease", job_id=long_id)
    require(after > before, f"长任务未续租：{long_id}，{before} → {after}")
    await outgoing.call("stop")
    await outgoing.call("release", job_id=long_id)
    long = await completed(
        incoming, long_id, outgoing, label, [(outgoing, 1, 10), (outgoing, 1, 100)]
    )
    await await_status(incoming, recovery_id, "running", percent=10)
    if kill:
        await outgoing.kill()
    else:
        await outgoing.call("drain")
        await outgoing.close()

    delayed = await completed(incoming, delayed_id, incoming, label, [(incoming, 1, 100)])
    require(delayed["history"][0]["started"] >= due, "跨版本延迟任务提前执行")
    retried = await completed(
        incoming, retry_id, incoming, label, [(outgoing, 1, 20), (incoming, 2, 100)]
    )
    first, second = retried["history"]
    require(second["started"] - first["finished"] >= RETRY_DELAY * 1000, "跨版本重试提前执行")
    recovery = await completed(
        incoming,
        recovery_id,
        incoming,
        label,
        [(outgoing, 1, 10), (incoming, 2, 100)],
        first_failure="lease_expired",
    )
    require(await incoming.call("enqueue", **queue_args) == short_id, "跨版本任务终态幂等失效")
    return {
        "jobs": {
            "short": short,
            "long": long,
            "delayed": delayed,
            "retry": retried,
            "recovery": recovery,
        },
        "continuous_jobs": pulse,
        "long_lease": [before, after],
        "delayed_due": due,
        "recovery": "forced_process_exit" if kill else "grace_period_elapsed",
    }


async def exercise(
    mode: str,
    old: tuple[Path, dict[str, str]],
    new: tuple[Path, dict[str, str]],
    env: dict[str, str],
) -> None:
    namespace = uuid4().hex
    async with (
        launch(old, mode, namespace, env) as initial,
        launch(new, mode, namespace, env) as upgraded,
    ):
        await initial.call("start")
        upgrade = await handoff(initial, upgraded, "upgrade", kill=False)
        async with launch(old, mode, namespace, env) as restored:
            require(restored.identity["pid"] != initial.identity["pid"], "回退未启动独立 Worker")
            for record in upgrade["jobs"].values():
                require(
                    await restored.call("completed", job_id=record["id"]) == record,
                    "回退前旧版本无法读取原任务",
                )
            rollback = await handoff(upgraded, restored, "rollback", kill=True)
            for record in (*upgrade["jobs"].values(), *rollback["jobs"].values()):
                require(
                    await restored.call("completed", job_id=record["id"]) == record,
                    "回退后任务结果、进度或历史发生变化",
                )
            require(
                await restored.call("enqueue", task="short", payload="upgrade", key="upgrade-short")
                == upgrade["jobs"]["short"]["id"],
                "回退后原幂等键失效",
            )
            post_id = await restored.call("enqueue", task="short", payload="restored")
            post_rollback = await completed(
                restored, post_id, restored, "restored", [(restored, 1, 100)]
            )
            queue = await empty_queue(restored)
    unclaimed_upgrade = await handoff_unclaimed_read(mode, old, new, env, wait_for_idle=True)
    unclaimed_rollback = await handoff_unclaimed_read(mode, new, old, env, wait_for_idle=False)
    print(
        json.dumps(
            {
                "topology": mode,
                "namespace": namespace,
                "initial": initial.identity,
                "upgraded": upgraded.identity,
                "restored": restored.identity,
                "upgrade": upgrade,
                "rollback": rollback,
                "post_rollback": post_rollback,
                "queue": queue,
                "unclaimed_read": {"upgrade": unclaimed_upgrade, "rollback": unclaimed_rollback},
            },
            ensure_ascii=False,
        ),
        flush=True,
    )


async def run_modes(
    mode: str,
    old: tuple[Path, dict[str, str]],
    new: tuple[Path, dict[str, str]],
    env: dict[str, str],
) -> None:
    for topology in MODES if mode == "all" else (mode,):
        await exercise(topology, old, new, env)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    add_artifact_arguments(parser)
    parser.add_argument("--old-artifact-dir", type=Path, default=ROOT / "dist" / BASELINE)
    parser.add_argument("--old-version", default=BASELINE)
    parser.add_argument("--python", default="3.14")
    parser.add_argument("--redis-client", default="8.2.0")
    parser.add_argument("--topology", choices=("all", *MODES), default="all")
    args = parser.parse_args()
    old = select_artifact(args.old_artifact_dir, args.old_version)
    new = select_artifact(args.artifact_dir, args.expected_version)
    require(old.version != new.version, "滚动升级必须使用不同版本的 wheel")

    container = checked_container()
    lab.check(container)
    server = lab.docker("exec", container, "redis-server", "--version")
    env = isolated_env()
    with tempfile.TemporaryDirectory(prefix="runrill-rolling-") as tmp:
        work = Path(tmp)
        client = f"redis=={args.redis_client}"
        initial = install_wheel(old, work / "old", args.python, client, env=env)
        candidate = install_wheel(new, work / "new", args.python, client, env=env)
        require(
            initial[1]["redis"] == candidate[1]["redis"] == args.redis_client,
            "redis-py 安装版本不符",
        )
        print(
            json.dumps(
                {"redis_server": server, "old": initial[1], "new": candidate[1]}, ensure_ascii=False
            ),
            flush=True,
        )
        asyncio.run(run_modes(args.topology, initial, candidate, env))
    old.verify_digest()
    new.verify_digest()


if __name__ == "__main__":
    main()
