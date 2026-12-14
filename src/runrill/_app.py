from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from hashlib import sha256
from types import TracebackType
from typing import Any, Generic, ParamSpec, Self, TypeVar

from redis.exceptions import ResponseError

from . import _scripts
from ._connection import Connection
from ._model import (
    ConfigurationError,
    EnqueueOptions,
    IdempotencyConflict,
    InvalidPayload,
    JobFailed,
    JobNotFound,
    QueueFull,
    Route,
    Status,
    decode,
    encode,
    identifier,
    positive,
)

P = ParamSpec("P")
R = TypeVar("R")


@dataclass(frozen=True)
class TaskContext:
    job_id: str
    attempt: int
    fence: int
    token: str


@dataclass(frozen=True)
class Job(Generic[R]):
    app: Runrill
    id: str

    async def _read(self, *fields: str) -> list[bytes | None]:
        db = await self.app._db()
        values: list[bytes | None] = await db.hmget(self.app._keys(self.id)[1], ["v", *fields])
        if values[0] is None:
            raise JobNotFound(self.id)
        if values[0] != b"1":
            raise ConfigurationError("任务版本不兼容")
        return values[1:]

    async def status(self) -> Status:
        (value,) = await self._read("status")
        return Status((value or b"").decode())

    async def history(self) -> list[dict[str, Any]]:
        """最近 100 次已结束的执行，按时间先后排列。"""
        await self.status()
        db = await self.app._db()
        return [decode(item) for item in await db.lrange(self.app._keys(self.id)[5], 0, -1)]

    async def parent_id(self) -> str | None:
        (parent,) = await self._read("parent")
        return parent.decode() if parent else None

    async def result(self, timeout: float | None = None) -> R:  # noqa: ASYNC109
        """等待结果，等待超时不会影响任务本身。"""
        async with asyncio.timeout(timeout):
            pause = 0.01
            while True:
                status, data = await self._read("status", "result")
                if status == b"succeeded":
                    result: R = decode(data or b"")
                    return result
                if status == b"failed":
                    raise JobFailed((data or b"failed").decode())
                await asyncio.sleep(pause)
                pause = min(0.25, pause * 1.5)


class Task(Generic[P, R]):
    def __init__(
        self, app: Runrill, fn: Callable[P, Awaitable[R]], name: str, context: bool | None
    ) -> None:
        if not inspect.iscoroutinefunction(fn):
            raise TypeError("任务必须为 async 函数")
        self.app = app
        self.name = identifier(name)
        self.fn = fn
        self.signature = inspect.signature(fn)
        params = list(self.signature.parameters.values())
        annotated = [
            p for p in params if p.annotation in (TaskContext, "TaskContext", "runrill.TaskContext")
        ]
        if context is None:
            context = bool(annotated)
        if context and (
            not params
            or params[0].kind
            not in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
            or (annotated and annotated != params[:1])
        ):
            raise TypeError("上下文须为首个位置参数")
        self.context = context

    def _bind(self, args: Sequence[Any], kwargs: Mapping[str, Any]) -> None:
        self.signature.bind(*([None] if self.context else []), *args, **kwargs)

    async def enqueue(self, *args: P.args, **kwargs: P.kwargs) -> Job[R]:
        return await self.app.enqueue(self.name, args, kwargs)


class Runrill:
    """一个逻辑队列，生命周期由调用方管理。"""

    def __init__(
        self,
        url: str = "redis://localhost:6379/0",
        *,
        namespace: str = "default",
        queue: str = "default",
        partitions: int = 4,
        retention: float = 86400,
        max_pending: int = 100000,
        cluster: bool = False,
        sentinels: Sequence[tuple[str, int]] | None = None,
        service_name: str | None = None,
        client: Any = None,
        redis_options: Mapping[str, Any] | None = None,
        sentinel_options: Mapping[str, Any] | None = None,
    ) -> None:
        self.route = Route(namespace, queue, partitions)
        self._ttl = max(1, round(positive(retention) * 1000))
        if type(max_pending) is not int or not 1 <= max_pending <= 10**9:
            raise ConfigurationError("分区积压上限超出范围")
        self.max_pending = max_pending
        self._connection = Connection(
            url,
            cluster=cluster,
            sentinels=sentinels,
            service_name=service_name,
            client=client,
            redis_options=redis_options,
            sentinel_options=sentinel_options,
        )
        self._tasks: dict[str, Task[..., Any]] = {}
        self._lock = asyncio.Lock()
        self._client: Any = None

    def task(
        self, *, name: str | None = None, context: bool | None = None
    ) -> Callable[[Callable[P, Awaitable[R]]], Task[P, R]]:
        def register(fn: Callable[P, Awaitable[R]]) -> Task[P, R]:
            task = Task(self, fn, fn.__name__ if name is None else name, context)
            if task.name in self._tasks:
                raise ConfigurationError("重复任务名")
            self._tasks[task.name] = task
            return task

        return register

    async def start(self) -> Self:
        async with self._lock:
            if self._client is None:
                try:
                    db = await self._connection.connect()
                    config = f"2:{self.route.partitions}:{self._ttl}:{self.max_pending}"
                    if not await db.eval(_scripts.INIT, 1, self.route.prefix(0) + "config", config):
                        raise ConfigurationError("分区数或版本不一致")
                    for p in range(self.route.partitions):
                        await self._group(db, p)
                    self._client = db
                except BaseException:
                    await self._connection.aclose()
                    raise
        return self

    async def _group(self, db: Any, p: int) -> None:
        try:
            await db.xgroup_create(self.route.prefix(p) + "ready", "workers", id="0", mkstream=True)
        except ResponseError as exc:
            if not str(exc).startswith("BUSYGROUP"):
                raise

    async def aclose(self) -> None:
        async with self._lock:
            self._client = None
            await self._connection.aclose()

    async def __aenter__(self) -> Self:
        return await self.start()

    async def __aexit__(
        self, typ: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        await self.aclose()

    async def _db(self) -> Any:
        if self._client is None:
            await self.start()
        return self._client

    def _keys(self, job_id: str, digest: str = "-") -> list[str]:
        prefix = self.route.prefix(self.route.parse(job_id))
        return [
            prefix + suffix
            for suffix in (
                "ready",
                "job:" + job_id,
                "leases",
                "scheduled",
                "dlq",
                "history:" + job_id,
                "idem:" + digest,
                "events:" + job_id,
            )
        ]

    async def _transition_keys(self, job_id: str) -> list[str]:
        db = await self._db()
        keys = self._keys(job_id)
        key = await db.hget(keys[1], "idem")
        if key:
            if not key.startswith(keys[6][:-1].encode()) or len(key) != len(keys[6]) + 63:
                raise InvalidPayload("幂等索引不属于当前分区")
            keys[6] = key.decode()
        return keys

    async def dead_letters(
        self, partition: int = 0, *, offset: int = 0, limit: int = 50
    ) -> list[Job[Any]]:
        if not (0 <= partition < self.route.partitions and 0 <= offset and 1 <= limit <= 100):
            raise ValueError("分页或分区无效")
        db = await self._db()
        ids = await db.eval(_scripts.DEAD, 1, self.route.prefix(partition) + "dlq", offset, limit)
        return [self.get_job(raw.decode()) for raw in ids]

    async def redrive(self, job_id: str, *, idempotency_key: str) -> Job[Any]:
        """受信任的调用方用新幂等键重投失败任务。"""
        if not idempotency_key:
            raise ValueError("重投必须指定新幂等键")
        status, body = await self.get_job(job_id)._read("status", "body")
        if status != b"failed":
            raise ValueError("只能重投失败任务")
        return await self._enqueue(decode(body or b""), EnqueueOptions(idempotency_key), job_id)

    def get_job(self, job_id: str) -> Job[Any]:
        self.route.parse(job_id)
        return Job(self, job_id)

    def _resolve(self, body: Any) -> Task[..., Any]:
        if (
            type(body) is not dict
            or set(body) != {"name", "args", "kwargs"}
            or type(body["name"]) is not str
            or body["name"] not in self._tasks
            or type(body["args"]) is not list
            or type(body["kwargs"]) is not dict
        ):
            raise InvalidPayload("任务未注册或请求格式错误")
        task = self._tasks[body["name"]]
        task._bind(body["args"], body["kwargs"])
        return task

    async def enqueue(
        self,
        name: str,
        args: Sequence[Any] = (),
        kwargs: Mapping[str, Any] | None = None,
        *,
        options: EnqueueOptions | None = None,
    ) -> Job[Any]:
        body = {"name": name, "args": list(args), "kwargs": dict(kwargs or {})}
        return await self._enqueue(body, options or EnqueueOptions(), "")

    async def _enqueue(self, body: Any, options: EnqueueOptions, parent: str) -> Job[Any]:
        self._resolve(body)
        payload = encode(body)
        key = options.idempotency_key
        digest = "-"
        fingerprint = ""
        if key is not None:
            if type(key) is not str or not 1 <= len(key.encode()) <= 256:
                raise ValueError("幂等键必须为 1–256 字节")
            digest = sha256(key.encode()).hexdigest()
            fingerprint = sha256((payload + "|" + parent).encode()).hexdigest()
        job_id = self.route.new_id(key)
        keys = self._keys(job_id, digest)
        db = await self._db()
        actual = await db.eval(
            _scripts.ENQUEUE,
            len(keys),
            *keys,
            job_id,
            payload,
            fingerprint,
            self.max_pending,
            parent,
        )
        if actual == b"conflict":
            raise IdempotencyConflict("幂等键已被其他请求占用")
        if actual == b"full":
            raise QueueFull("分区已满")
        return self.get_job(actual.decode())
