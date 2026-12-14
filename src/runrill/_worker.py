from __future__ import annotations

import asyncio
import logging
from collections import deque
from contextlib import suppress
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
        self._warn_at = 0.0
        self._abandon = False
        self._cursors: dict[int, bytes] = {}
        self._pending: deque[Message] = deque()

    def _warn(self, message: str) -> None:
        now = asyncio.get_running_loop().time()
        if now >= self._warn_at:
            logger.warning("%s，队列 %s", message, self.app.route.queue)
            self._warn_at = now + 5

    def stop(self) -> None:
        self._stop.set()

    async def _heartbeat(
        self, keys: list[str], proof: tuple[Any, ...], handler: asyncio.Task[Any], ctx: TaskContext
    ) -> None:
        db = await self.app._db()
        while not handler.done() and not self._abandon:
            await asyncio.sleep(min(0.5, self._lease / 3000))
            try:
                valid = await db.eval(_scripts.HEARTBEAT, len(keys), *keys, *proof, self._lease)
            except REDIS_ERRORS:
                self._warn("续租失败，等待重新确认")
                continue
            if valid == 2:
                ctx._signal.set()
                await asyncio.sleep(min(0.1, self._lease / 4000))
                handler.cancel()
                return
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
        ctx = TaskContext(job_id, attempt, fence, token, self.app, proof)
        retries, retry_ms = 0, 0
        try:
            if version != b"1" or not raw:
                raise InvalidPayload("版本不兼容")
            body = decode(raw)
            task = self.app._resolve(body)
            retries, retry_ms = task.max_retries, task.retry_ms
            logger.info("开始执行 %s，尝试 %d", job_id, attempt)
            handler = asyncio.create_task(self._invoke(body, ctx))
            pulse = asyncio.create_task(self._heartbeat(keys, proof, handler, ctx))
            deadline = asyncio.timeout(task.timeout)
            try:
                async with deadline:
                    result = encode(await handler)
                if deadline.expired():
                    status, result = "failed", "timeout"
                else:
                    status = "succeeded"
            except TimeoutError:
                status, result = "failed", "timeout" if deadline.expired() else "handler_error"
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
        if self._abandon:
            return
        committed = await db.eval(
            _scripts.FINISH,
            len(keys),
            *keys,
            *proof,
            status,
            result,
            self.app._ttl,
            retries,
            retry_ms,
        )

        if not committed:
            self._warn("未持有有效租约，放弃提交")
        else:
            logger.info("已提交任务执行记录 %s，尝试 %d", job_id, attempt)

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

    async def _due(self, p: int, suffix: str, script: str) -> None:
        db = await self.app._db()
        index = self.app.route.prefix(p) + suffix
        for raw in await db.eval(_scripts.DUE, 1, index):
            try:
                job_id = raw.decode()
                if self.app.route.parse(job_id) != p:
                    raise ValueError
            except ValueError:
                await db.zrem(index, raw)
                logger.warning("清理无效到期索引，分区 %d", p)
                continue
            keys = await self.app._transition_keys(job_id)
            await db.eval(script, len(keys), *keys, job_id, self.app._ttl)

    async def _maintain(self) -> None:
        db = await self.app._db()
        for p in range(self.app.route.partitions):
            if self._stop.is_set():
                return
            prefix = self.app.route.prefix(p)
            await self._due(p, "leases", _scripts.RECOVER)
            await self._due(p, "scheduled", _scripts.PROMOTE)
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
            self._scan_at = loop.time() + min(0.2, self._lease / 2000)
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

    async def _pause(self, seconds: float) -> None:
        with suppress(TimeoutError):
            await asyncio.wait_for(self._stop.wait(), seconds)

    async def _retire(self) -> None:
        db = await self.app._db()
        with suppress(*REDIS_ERRORS, TimeoutError):
            async with asyncio.timeout(1):
                for p in range(self.app.route.partitions):
                    stream = self.app.route.prefix(p) + "ready"
                    await db.eval(_scripts.RETIRE, 1, stream, self._owner)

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
                            active,
                            timeout=min(0.1, self.poll_interval),
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        continue
                    item = await self._next()
                    if item is None:
                        await self._pause(self.poll_interval)
                    elif not self._stop.is_set():
                        active.add(asyncio.create_task(self._execute(*item)))
                except REDIS_ERRORS:
                    self._warn("Redis 操作失败，将重新检查队列")
                    await self._pause(max(self.poll_interval, 0.1))
        finally:
            if active:
                _, pending = await asyncio.wait(active, timeout=self.shutdown_timeout)
                self._abandon = bool(pending)
                for t in pending:
                    t.cancel()
                await asyncio.gather(*active, return_exceptions=True)
            await self._retire()
