from __future__ import annotations

import asyncio
from uuid import uuid4

from . import _scripts
from ._app import Runrill, TaskContext
from ._model import InvalidPayload, decode, encode, positive


class Worker:
    """按分区轮询，无额外预取。调用方负责关闭应用。"""

    def __init__(
        self,
        app: Runrill,
        *,
        concurrency: int = 8,
        poll_interval: float = 0.05,
        shutdown_timeout: float = 10,
    ) -> None:
        if type(concurrency) is not int or not 1 <= concurrency <= 1024:
            raise ValueError("并发数必须为 1–1024")
        self.app = app
        self.concurrency = concurrency
        self.poll_interval = positive(poll_interval)
        self.shutdown_timeout = positive(shutdown_timeout)
        self._stop = asyncio.Event()
        self._owner = uuid4().hex
        self._index = 0

    def stop(self) -> None:
        self._stop.set()

    async def _execute(self, job_id: str, mid: bytes, gen: bytes) -> None:
        keys = self.app._keys(job_id)
        db = await self.app._db()
        proof = (mid, gen, self._owner, uuid4().hex)
        claim = await db.eval(_scripts.CLAIM, len(keys), *keys, *proof)
        if not claim:
            return
        try:
            if claim[0] != b"1":
                raise InvalidPayload("版本不兼容")
            body = decode(claim[1])
            task = self.app._resolve(body)
            args = body["args"]
            if task.context:
                args.insert(0, TaskContext(job_id, 1))
            result = encode(await task.fn(*args, **body["kwargs"]))
            status = "succeeded"
        except InvalidPayload:
            status, result = "failed", "invalid_payload"
        except Exception:  # noqa: BLE001 - 用户异常仅保留错误码
            status, result = "failed", "handler_error"
        await db.eval(_scripts.FINISH, len(keys), *keys, *proof, status, result, self.app._ttl)

    async def _next(self) -> tuple[str, bytes, bytes] | None:
        db = await self.app._db()
        for _ in range(self.app.route.partitions):
            p = self._index
            self._index = (p + 1) % self.app.route.partitions
            stream = self.app.route.prefix(p) + "ready"
            rows = await db.xreadgroup("workers", self._owner, {stream: ">"}, count=1)
            if rows:
                mid, fields = rows[0][1][0]
                return fields[b"id"].decode(), mid, fields[b"gen"]
        return None

    async def run(self) -> None:
        await self.app.start()
        active: set[asyncio.Task[None]] = set()
        try:
            while not self._stop.is_set():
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
                else:
                    active.add(asyncio.create_task(self._execute(*item)))
        finally:
            if active:
                _, pending = await asyncio.wait(active, timeout=self.shutdown_timeout)
                for t in pending:
                    t.cancel()
                await asyncio.gather(*active, return_exceptions=True)
