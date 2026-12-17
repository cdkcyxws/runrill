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
from ._connection import is_redis_access_error
from ._model import InvalidPayload, decode, encode, positive

logger = logging.getLogger("runrill.worker")
REDIS_ERRORS = (RedisError, RedisClusterException, OSError)
Message = tuple[str, bytes, bytes]
Delivery = tuple[int, bytes, dict[bytes, bytes]]
MAINTENANCE_BATCH = 8
READ_BATCH = 8
PAGE_SIZE = 16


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
        self._scan_index = 0
        self._scan_at = 0.0
        self._hot: int | None = None
        self._ready_hints: dict[int, None] = {}
        self._warn_at = 0.0
        self._abandon = False
        self._running = False
        self._cursors: dict[int, bytes] = {}
        self._offsets: dict[tuple[int, str], int] = {}
        self._record_warn_at: dict[tuple[int, str, str], float] = {}
        self._read_partitions: set[int] = set()
        self._deliveries: set[int] = set()
        self._pending: deque[Delivery] = deque()

    def _warn(self, message: str) -> None:
        now = asyncio.get_running_loop().time()
        if now >= self._warn_at:
            logger.warning("%s，队列 %s", message, self.app.route.queue)
            self._warn_at = now + 5

    def _warn_record(self, p: int, operation: str, reason: str) -> None:
        now = asyncio.get_running_loop().time()
        key = (p, operation, reason)
        if now >= self._record_warn_at.get(key, 0):
            logger.warning("Redis 记录异常，分区 %d，操作 %s，原因 %s", p, operation, reason)
            self._record_warn_at[key] = now + 5

    def _record_error(self, p: int, operation: str, exc: ResponseError) -> None:
        reason = str(exc).split(" ", 1)[0]
        if reason not in {"WRONGTYPE", "BADRECORD"}:
            raise exc
        self._warn_record(p, operation, reason)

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
            except REDIS_ERRORS as exc:
                if is_redis_access_error(exc):
                    handler.cancel()
                    raise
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
        try:
            keys = await self.app._transition_keys(job_id)
            db = await self.app._db()
            if self._stop.is_set():
                await self._requeue((job_id, mid, gen), self._owner)
                return
            token = uuid4().hex
            request = (job_id, mid, gen, self._owner, token)
            claim = await db.eval(
                _scripts.CLAIM, len(keys), *keys, *request, self._lease, self.app._ttl
            )
        except ResponseError as exc:
            self._record_error(self.app.route.parse(job_id), "领取任务", exc)
            return
        if not claim:
            return
        version, raw, fence, attempt = claim
        proof = (*request, fence)
        ctx = TaskContext(job_id, attempt, fence, token, self.app, proof)
        retries, retry_ms = 0, 0
        pulse_access_error = None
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
                (pulse_result,) = await asyncio.gather(pulse, return_exceptions=True)
                if isinstance(pulse_result, BaseException) and is_redis_access_error(pulse_result):
                    pulse_access_error = pulse_result
        except InvalidPayload:
            status, result = "failed", "invalid_payload"
        except Exception:  # noqa: BLE001 - 用户异常仅保留错误码
            status, result = "failed", "handler_error"
        if pulse_access_error is not None:
            raise pulse_access_error
        if self._abandon:
            return
        try:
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
        except ResponseError as exc:
            self._record_error(self.app.route.parse(job_id), "提交任务", exc)
            return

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

    async def _requeue(self, item: Message, owner: str = "") -> None:
        job_id, mid, gen = item
        db = await self.app._db()
        ready, job, leases, *_ = self.app._keys(job_id)
        await db.eval(
            _scripts.REQUEUE,
            3,
            ready,
            job,
            leases,
            job_id,
            mid,
            gen,
            owner,
            0 if owner else self._lease,
        )

    async def _due(
        self, db: Any, p: int, suffix: str, script: str, page: list[bytes] | None
    ) -> bool:
        if page is None:
            self._warn_record(p, suffix, "WRONGTYPE")
            return False
        kept = 0
        transitioned = False
        for raw in page:
            if self._stop.is_set():
                return False
            try:
                job_id = raw.decode()
                if self.app.route.parse(job_id) != p:
                    raise ValueError
            except ValueError:
                await db.zrem(self.app.route.prefix(p) + suffix, raw)
                logger.warning("清理无效到期索引，分区 %d", p)
                continue
            try:
                keys = await self.app._transition_keys(job_id)
                if await db.eval(script, len(keys), *keys, job_id, self.app._ttl):
                    transitioned = True
            except ResponseError as exc:
                self._record_error(p, suffix, exc)
                kept += 1
        # 成功提交移除了当前记录。翻页时只跳过仍留在索引中的异常记录。
        cursor = (p, suffix)
        self._offsets[cursor] = self._offsets.get(cursor, 0) + kept if len(page) == PAGE_SIZE else 0
        return transitioned

    async def _maintain(self) -> None:
        db = await self.app._db()
        partitions = self.app.route.partitions
        batch = min(partitions, MAINTENANCE_BATCH)
        now = asyncio.get_running_loop().time()
        interval = min(0.2, self._lease / 2000) * batch / partitions
        # 只追赶一批，避免暂停后连续补跑已错过的巡检。
        self._scan_at = max((self._scan_at or now) + interval, now)
        targets = [(self._scan_index + i) % partitions for i in range(batch)]
        self._scan_index = (self._scan_index + batch) % partitions
        async with db.pipeline(transaction=False) as pipe:
            for p in targets:
                prefix = self.app.route.prefix(p)
                pipe.eval(
                    _scripts.MAINTAIN,
                    5,
                    prefix + "ready",
                    prefix + "leases",
                    prefix + "scheduled",
                    prefix + "dlq",
                    prefix + "retired",
                    self._offsets.get((p, "leases"), 0),
                    self._offsets.get((p, "scheduled"), 0),
                    self._cursors.get(p, b"0-0"),
                    self._lease,
                    PAGE_SIZE,
                )
            if self._stop.is_set():
                return
            pages = await pipe.execute(raise_on_error=False)
        for p, page in zip(targets, pages, strict=True):
            if self._stop.is_set():
                return
            if isinstance(page, ResponseError):
                if str(page).startswith("NOGROUP"):
                    await self.app._group(db, p)
                else:
                    self._record_error(p, "维护队列", page)
                continue
            if isinstance(page, Exception):
                raise page
            leases, due, cursor, pending, dlq, retired = page
            self._cursors[p] = cursor
            if not dlq:
                self._warn_record(p, "dlq", "WRONGTYPE")
            if not retired:
                self._warn_record(p, "retired", "WRONGTYPE")
            recovered = await self._due(db, p, "leases", _scripts.RECOVER, leases)
            promoted = await self._due(db, p, "scheduled", _scripts.PROMOTE, due)
            if recovered or promoted:
                self._ready_hints[p] = None
            for mid, fields in pending:
                if self._stop.is_set():
                    return
                try:
                    if item := await self._message(
                        p, mid, dict(zip(fields[::2], fields[1::2], strict=True))
                    ):
                        await self._requeue(item)
                except ResponseError as exc:
                    self._record_error(p, "检查待确认消息", exc)

    async def _read(self, db: Any, p: int, capacity: int) -> None:
        if self._stop.is_set():
            return
        stream = self.app.route.prefix(p) + "ready"
        self._read_partitions.add(p)
        try:
            rows = await db.xreadgroup("workers", self._owner, {stream: ">"}, count=capacity)
            if rows:
                self._deliveries.add(p)
                self._hot = p
                self._pending.extend((p, mid, fields) for mid, fields in rows[0][1])
            elif self._hot == p:
                self._hot = None
        except ResponseError as exc:
            if str(exc).startswith("NOGROUP"):
                await self.app._group(db, p)
            else:
                self._record_error(p, "读取队列", exc)

    async def _pop(self) -> Message | None:
        while self._pending and not self._stop.is_set():
            p, mid, fields = self._pending.popleft()
            try:
                if item := await self._message(p, mid, fields):
                    return item
            except ResponseError as exc:
                self._record_error(p, "解析队列消息", exc)
        return None

    async def _next(self, capacity: int) -> Message | None:
        db = await self.app._db()
        loop = asyncio.get_running_loop()
        partitions = self.app.route.partitions
        for i in range(partitions):
            if self._stop.is_set():
                return None
            if i % READ_BATCH == 0 and loop.time() >= self._scan_at:
                await self._maintain()
                if self._stop.is_set():
                    return None
            if item := await self._pop():
                return item
            # 给刚有工作的分区一次额外机会，固定游标仍推进以发现其他分区的新工作。
            if i == READ_BATCH and self._hot is not None and self._hot != self._index:
                await self._read(db, self._hot, capacity)
                if item := await self._pop():
                    return item
            p = self._index
            self._index = (p + 1) % partitions
            await self._read(db, p, capacity)
            self._ready_hints.pop(p, None)
            if item := await self._pop():
                return item
            # 常规游标先推进，再读取维护刚发现可能有消息的分区。
            if i % READ_BATCH == 0 and self._ready_hints:
                hint = next(iter(self._ready_hints))
                del self._ready_hints[hint]
                await self._read(db, hint, capacity)
                if item := await self._pop():
                    return item
        return None

    async def _pause(self, seconds: float) -> None:
        with suppress(TimeoutError):
            await asyncio.wait_for(self._stop.wait(), seconds)

    async def _idle(self) -> None:
        # 空队列按 poll_interval 重读，等待期间仍推进到期维护。
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.poll_interval
        while not self._stop.is_set():
            now = loop.time()
            if now >= deadline or self._ready_hints:
                return
            if now >= self._scan_at:
                await self._maintain()
            else:
                await self._pause(min(deadline, self._scan_at) - now)

    async def _return_pending(self) -> None:
        with suppress(TimeoutError):
            async with asyncio.timeout(1):
                while self._pending:
                    p, mid, fields = self._pending.popleft()
                    with suppress(*REDIS_ERRORS):
                        if item := await self._message(p, mid, fields):
                            await self._requeue(item, self._owner)

    async def _retire(self) -> None:
        if not self._read_partitions:
            return
        db = await self.app._db()
        partitions = [*self._deliveries, *self._read_partitions.difference(self._deliveries)]
        with suppress(*REDIS_ERRORS, TimeoutError):
            async with asyncio.timeout(1):
                for i in range(0, len(partitions), MAINTENANCE_BATCH):
                    async with db.pipeline(transaction=False) as pipe:
                        targets = partitions[i : i + MAINTENANCE_BATCH]
                        for p in targets:
                            prefix = self.app.route.prefix(p)
                            pipe.eval(
                                _scripts.RETIRE,
                                2,
                                prefix + "ready",
                                prefix + "retired",
                                self._owner,
                            )
                        results = await pipe.execute(raise_on_error=False)
                    for p, result in zip(targets, results, strict=True):
                        if isinstance(result, ResponseError) and str(result).startswith(
                            "WRONGTYPE"
                        ):
                            self._warn_record(p, "退役消费者", "WRONGTYPE")

    async def run(self) -> None:
        await self.app.start()
        if self._running:
            raise RuntimeError("Worker 已在运行")
        self._running = True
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
                    item = await self._next(min(READ_BATCH, self.concurrency - len(active)))
                    if item is None:
                        await self._idle()
                    elif self._stop.is_set():
                        await self._requeue(item, self._owner)
                    else:
                        active.add(asyncio.create_task(self._execute(*item)))
                except REDIS_ERRORS as exc:
                    if is_redis_access_error(exc):
                        raise
                    self._warn("Redis 操作失败，将重新检查队列")
                    await self._pause(max(self.poll_interval, 0.1))
        finally:
            self._stop.set()
            try:
                await self._return_pending()
                if active:
                    _, pending = await asyncio.wait(active, timeout=self.shutdown_timeout)
                    self._abandon = bool(pending)
                    for t in pending:
                        t.cancel()
                    results = await asyncio.gather(*active, return_exceptions=True)
                else:
                    results = []
                await self._retire()
                for result in results:
                    if isinstance(result, BaseException) and is_redis_access_error(result):
                        raise result
            finally:
                self._running = False
