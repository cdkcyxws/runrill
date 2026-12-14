"""命令行入口。模块名和搜索目录仅由受信任的本地操作者提供。"""

from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing
import os
import signal
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from importlib import import_module
from multiprocessing.connection import Connection, wait
from pathlib import Path
from types import FrameType
from typing import Any, NoReturn

from ._app import Runrill
from ._model import IdempotencyConflict, JobNotFound
from ._scheduler import Scheduler
from ._worker import Worker


class _UsageError(Exception):
    pass


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        # argparse 的原始错误可能拼入幂等键或其他敏感实参。
        raise _UsageError


def _parse() -> argparse.Namespace:
    parser = _Parser(prog="runrill", description="从可信本地 Python 模块加载 Runrill 配置")
    commands = parser.add_subparsers(dest="command", required=True)
    for name, help_text in (
        ("worker", "消费任务"),
        ("scheduler", "运行定时调度器"),
        ("status", "查询任务状态"),
        ("dead", "按分区列出死信 ID"),
        ("redrive", "用新幂等键重投失败任务"),
    ):
        command = commands.add_parser(name, help=help_text, allow_abbrev=False)
        command.add_argument("target", metavar="module:object")
        command.add_argument("--app-dir", type=Path, help="可信本地模块所在目录的绝对路径")
        if name in ("worker", "scheduler"):
            command.add_argument("--stop-file", type=Path, help="在此路径创建文件以请求优雅停机")
            command.add_argument("--shutdown-timeout", type=float, default=10)
        if name == "worker":
            command.add_argument("--processes", type=int, default=1)
            command.add_argument("--concurrency", type=int, default=8)
            command.add_argument("--lease", type=float, default=30)
        if name in ("status", "redrive"):
            command.add_argument("job_id")
        if name == "dead":
            command.add_argument("--partition", type=int, default=0)
            command.add_argument("--offset", type=int, default=0)
            command.add_argument("--limit", type=int, default=50)
        if name == "redrive":
            command.add_argument("--idempotency-key", required=True)
            command.add_argument("--confirm", action="store_true", required=True)

    args = parser.parse_args()
    module, _, attr = args.target.partition(":")
    if not attr.isidentifier() or not all(part.isidentifier() for part in module.split(".")):
        raise _UsageError
    if args.app_dir is not None and (not args.app_dir.is_absolute() or not args.app_dir.is_dir()):
        raise _UsageError
    if args.command in ("worker", "scheduler") and not 0 < args.shutdown_timeout <= 86400:
        raise _UsageError
    if args.command == "worker" and not (
        1 <= args.processes <= 64
        and 1 <= args.concurrency <= 1024
        and 0.1 <= args.lease <= 315360000
    ):
        raise _UsageError
    if args.command == "dead" and not (
        args.partition >= 0 and args.offset >= 0 and 1 <= args.limit <= 100
    ):
        raise _UsageError
    if args.command == "redrive" and not 1 <= len(args.idempotency_key.encode()) <= 256:
        raise _UsageError
    return args


def _load(args: argparse.Namespace) -> Runrill | Scheduler:
    if args.app_dir is not None:
        sys.path.insert(0, str(args.app_dir))
    module, attr = args.target.split(":")
    target = getattr(import_module(module), attr)
    if args.command == "scheduler":
        if isinstance(target, Scheduler):
            return target
    elif isinstance(target, Runrill):
        return target
    raise TypeError


def _output(data: dict[str, Any], *, error: bool = False) -> None:
    stream = sys.stderr if error else sys.stdout
    stream.write(json.dumps(data, separators=(",", ":")) + "\n")
    stream.flush()


async def _query(args: argparse.Namespace, app: Runrill) -> dict[str, Any]:
    async with app:
        if args.command == "dead":
            jobs = await app.dead_letters(args.partition, offset=args.offset, limit=args.limit)
            return {"jobs": [job.id for job in jobs]}
        if args.command == "redrive":
            job = await app.redrive(args.job_id, idempotency_key=args.idempotency_key)
            return {"job_id": job.id, "parent_id": args.job_id}
        job = app.get_job(args.job_id)
        return {"job_id": job.id, "status": await job.status()}


@contextmanager
def _signals() -> Iterator[Callable[[], bool]]:
    requested = False

    def request_stop(signum: int, frame: FrameType | None) -> None:
        nonlocal requested
        requested = True

    with ExitStack() as stack:
        for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
            signum = getattr(signal, name, None)
            if signum is not None:
                previous = signal.signal(signum, request_stop)
                stack.callback(signal.signal, signum, previous)
        yield lambda: requested


async def _serve(service: Worker | Scheduler, stop: Callable[[], bool], pipe: Connection) -> None:
    async with service.app:
        if stop() or wait([pipe], timeout=0):
            return
        role = "worker" if isinstance(service, Worker) else "scheduler"
        info = {"role": role, "pid": os.getpid()}
        await asyncio.to_thread(_output, {"event": "started", **info})
        running = asyncio.create_task(service.run())
        try:
            while not stop() and not wait([pipe], timeout=0) and not running.done():
                await asyncio.wait({running}, timeout=0.05)
        finally:
            service.stop()
            await running
    await asyncio.to_thread(_output, {"event": "stopped", **info})


def _child(args: argparse.Namespace, pipe: Connection) -> None:
    # spawn 保证连接、注册表和事件循环在子进程内创建，不复用父进程的套接字。
    try:
        with pipe, _signals() as stop:
            target = _load(args)
            service = (
                target
                if isinstance(target, Scheduler)
                else Worker(
                    target,
                    concurrency=args.concurrency,
                    lease=args.lease,
                    shutdown_timeout=args.shutdown_timeout,
                )
            )
            asyncio.run(_serve(service, stop, pipe))
    except BaseException:  # noqa: BLE001 - 子进程异常统一交由父进程报告
        # 父进程统一报告失败，防止 multiprocessing 打印配置模块的异常内容。
        raise SystemExit(1) from None


def _supervise(args: argparse.Namespace) -> bool:
    context = multiprocessing.get_context("spawn")
    children = []
    failed = False
    with _signals() as stop:
        try:
            # 每个子进程独占一根管道。父进程异常消失时，读端也能观察到 EOF。
            with ExitStack() as senders:
                for _ in range(getattr(args, "processes", 1)):
                    if stop() or (args.stop_file and args.stop_file.exists()):
                        break
                    reader, writer = context.Pipe(duplex=False)
                    senders.callback(writer.close)
                    with reader:
                        child = context.Process(target=_child, args=(args, reader))
                        child.start()
                        children.append(child)
                while children and not stop() and all(c.exitcode is None for c in children):
                    if args.stop_file and args.stop_file.exists():
                        break
                    time.sleep(0.05)
        finally:
            # 整组共享同一截止时间，另给连接回收两秒。超时才强制结束失去响应的子进程。
            deadline = time.monotonic() + args.shutdown_timeout + 2
            for child in children:
                child.join(max(0, deadline - time.monotonic()))
            for child in children:
                if child.is_alive():
                    child.kill()
                    failed = True
            for child in children:
                child.join(max(0, deadline + 1 - time.monotonic()))
                failed |= child.exitcode != 0
                if not child.is_alive():
                    child.close()
    return not failed


def main() -> int:
    try:
        args = _parse()
    except (_UsageError, OSError, ValueError):
        _output({"error": "invalid_arguments", "help": "runrill --help"}, error=True)
        return 2
    try:
        if args.command in ("worker", "scheduler"):
            if _supervise(args):
                return 0
            error = "service_failed"
        else:
            app = _load(args)
            if not isinstance(app, Runrill):
                raise TypeError
            _output(asyncio.run(_query(args, app)))
            return 0
    except JobNotFound:
        error = "job_not_found"
    except IdempotencyConflict:
        error = "idempotency_conflict"
    except (Exception, SystemExit, KeyboardInterrupt):  # noqa: BLE001 - 命令行边界脱敏
        error = "command_failed"
    _output({"error": error}, error=True)
    return 1
