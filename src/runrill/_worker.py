from __future__ import annotations

import asyncio
import logging
from collections import deque
from typing import Any
from uuid import uuid4

from redis.exceptions import RedisClusterException, RedisError, ResponseError

from . import _scripts
from ._app import Runrill, TaskContext
from ._model import InvalidPayload, decode, encode, positive

logger = logging.getLogger("runrill.worker")
REDIS_ERRORS = (RedisError, RedisClusterException, OSError)
Message = tuple[str, bytes, bytes]


class Worker:
    """按分区轮询，租约以 Redis 服务器时间为准。调用方负责关闭应用。"""

    def __init__(
        self,
        app: Runrill,
        *,
        concurrency: int = 8,
        poll_interval: float = 0.05,
        shutdown_timeout: float = 10,
        lease: float = 30,
    ) -> None:
        if type(concurrency) is not int or not 1 <= concurrency <= 1024:
            raise ValueError("并发数必须为 1–1024")
        self.app = app
        self.concurrency = concurrency
        self.poll_interval = positive(poll_interval)
        self.shutdown_timeout = positive(shutdown_timeout)
        if positive(lease) < 0.1:
            raise ValueError("租约至少 100 毫秒")
        self._lease = round(lease * 1000)
        self._stop = asyncio.Event()
        self._owner = uuid4().hex
        self._index = 0
        self._scan_at = 0.0
        self._cursors: dict[int, bytes] = {}
        self._pending: deque[Message] = deque()

    def stop(self) -> None:
        self._stop.set()

    async def _heartbeat(
        self, keys: list[str], proof: tuple[Any, ...], handler: asyncio.Task[Any]
    ) -> None:
        db = await self.app._db()
        while not handler.done():
            await asyncio.sleep(self._lease / 3000)
            try:
                valid = await db.eval(_scripts.HEARTBEAT, len(keys), *keys, *proof, self._lease)
            except REDIS_ERRORS:
                logger.warning("续租失败，等待重新确认")
                continue
            if not valid:
                handler.cancel()
                return

    async def _invoke(self, body: Any, ctx: TaskContext) -> Any:
        task = self.app._resolve(body)
        args = body["args"]
        if task.context:
            args.insert(0, ctx)
        return await task.fn(*args, **body["kwargs"])

    async def _execute(self, job_id: str, mid: bytes, gen: bytes) -> None:
        keys = await self.app._transition_keys(job_id)
        db = await self.app._db()
        token = uuid4().hex
        request = (job_id, mid, gen, self._owner, token)
        claim = await db.eval(
            _scripts.CLAIM, len(keys), *keys, *request, self._lease, self.app._ttl
        )
        if not claim:
            return
        version, raw, fence, attempt = claim
        proof = (*request, fence)
        ctx = TaskContext(job_id, attempt, fence, token)
        try:
            if version != b"1" or not raw:
                raise InvalidPayload("版本不兼容")
            handler = asyncio.create_task(self._invoke(decode(raw), ctx))
            pulse = asyncio.create_task(self._heartbeat(keys, proof, handler))
            try:
                result = encode(await handler)
                status = "succeeded"
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if current and current.cancelling():
                    raise
                status, result = "failed", "handler_cancelled"
            finally:
                pulse.cancel()
                await asyncio.gather(pulse, return_exceptions=True)
        except InvalidPayload:
            status, result = "failed", "invalid_payload"
        except Exception:  # noqa: BLE001 - 用户异常仅保留错误码
            status, result = "failed", "handler_error"
        await db.eval(_scripts.FINISH, len(keys), *keys, *proof, status, result, self.app._ttl)

    async def _message(self, p: int, mid: bytes, fields: dict[bytes, bytes]) -> Message | None:
        try:
            job_id = fields[b"id"].decode()
            gen = fields[b"gen"]
            if (
                self.app.route.parse(job_id) != p
                or not gen.isdigit()
                or len(gen) > 10
                or not int(gen)
            ):
                raise ValueError
            return job_id, mid, gen
        except (ValueError, KeyError):
            prefix = self.app.route.prefix(p)
            db = await self.app._db()
            await db.eval(_scripts.QUARANTINE, 2, prefix + "ready", prefix + "invalid", mid)
            return None

    async def _maintain(self) -> None:
        db = await self.app._db()
        for p in range(self.app.route.partitions):
            if self._stop.is_set():
                return
            prefix = self.app.route.prefix(p)
            for raw in await db.eval(_scripts.DUE, 1, prefix + "leases"):
                try:
                    job_id = raw.decode()
                    if self.app.route.parse(job_id) != p:
                        raise ValueError
                except ValueError:
                    await db.zrem(prefix + "leases", raw)
                    logger.warning("清理无效租约索引，分区 %d", p)
                    continue
                keys = await self.app._transition_keys(job_id)
                await db.eval(_scripts.RECOVER, len(keys), *keys, job_id, self.app._ttl)
            await db.eval(_scripts.DEAD, 1, prefix + "dlq", 0, 0)
            try:
                rows = await db.xautoclaim(
                    prefix + "ready",
                    "workers",
                    self._owner,
                    self._lease,
                    self._cursors.get(p, b"0-0"),
                    count=1,
                )
            except ResponseError as exc:
                if "NOGROUP" not in str(exc):
                    raise
                await self.app._group(db, p)
                continue
            self._cursors[p] = rows[0]
            for mid, fields in rows[1]:
                if item := await self._message(p, mid, fields):
                    self._pending.append(item)

    async def _next(self) -> Message | None:
        db = await self.app._db()
        loop = asyncio.get_running_loop()
        if not self._pending and loop.time() >= self._scan_at:
            self._scan_at = loop.time() + min(1.0, self._lease / 2000)
            await self._maintain()
        if self._pending:
            return self._pending.popleft()
        for _ in range(self.app.route.partitions):
            p = self._index
            self._index = (p + 1) % self.app.route.partitions
            stream = self.app.route.prefix(p) + "ready"
            rows = await db.xreadgroup("workers", self._owner, {stream: ">"}, count=1)
            if rows:
                mid, fields = rows[0][1][0]
                return await self._message(p, mid, fields)
        return None

    async def run(self) -> None:
        await self.app.start()
        active: set[asyncio.Task[None]] = set()
        try:
            while not self._stop.is_set():
                try:
                    for completed in [t for t in active if t.done()]:
                        active.remove(completed)
                        completed.result()
                    if len(active) >= self.concurrency:
                        await asyncio.wait(
                            active, timeout=self.poll_interval, return_when=asyncio.FIRST_COMPLETED
                        )
                        continue
                    item = await self._next()
                    if item is None:
                        await asyncio.sleep(self.poll_interval)
                    elif not self._stop.is_set():
                        active.add(asyncio.create_task(self._execute(*item)))
                except REDIS_ERRORS:
                    logger.warning("Redis 操作失败，将重新检查队列")
                    await asyncio.sleep(max(self.poll_interval, 0.1))
        finally:
            if active:
                _, pending = await asyncio.wait(active, timeout=self.shutdown_timeout)
                for t in pending:
                    t.cancel()
                await asyncio.gather(*active, return_exceptions=True)
