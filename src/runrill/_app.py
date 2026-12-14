from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Generic, ParamSpec, Self, TypeVar

from redis.exceptions import ResponseError

from . import _scripts
from ._connection import Connection
from ._model import (
    ConfigurationError,
    InvalidPayload,
    JobFailed,
    JobNotFound,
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
        cluster: bool = False,
        sentinels: Sequence[tuple[str, int]] | None = None,
        service_name: str | None = None,
        client: Any = None,
        redis_options: Mapping[str, Any] | None = None,
        sentinel_options: Mapping[str, Any] | None = None,
    ) -> None:
        self.route = Route(namespace, queue, partitions)
        self._ttl = max(1, round(positive(retention) * 1000))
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
                    config = f"1:{self.route.partitions}"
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

    def _keys(self, job_id: str) -> list[str]:
        prefix = self.route.prefix(self.route.parse(job_id))
        return [prefix + "ready", prefix + "job:" + job_id]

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
        self, name: str, args: Sequence[Any] = (), kwargs: Mapping[str, Any] | None = None
    ) -> Job[Any]:
        body = {"name": name, "args": list(args), "kwargs": dict(kwargs or {})}
        self._resolve(body)
        payload = encode(body)
        job_id = self.route.new_id()
        keys = self._keys(job_id)
        db = await self._db()
        actual = await db.eval(_scripts.ENQUEUE, len(keys), *keys, job_id, payload)
        return self.get_job(actual.decode())
