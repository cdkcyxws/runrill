"""固定间隔和 UTC 五字段定时任务。调度位置由任务分区的 Redis 主节点持有。"""

from __future__ import annotations

import asyncio
import logging
import re
from calendar import monthrange
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import Any, Literal

from redis.exceptions import ClusterDownError, RedisClusterException, TryAgainError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from . import _scripts
from ._app import Runrill
from ._model import ConfigurationError, encode, identifier, positive

logger = logging.getLogger("runrill.scheduler")


def _field(token: str, low: int, high: int) -> tuple[int, ...]:
    if token == "*":
        return tuple(range(low, high + 1))
    if re.fullmatch(r"[0-9]{1,2}", token) and low <= int(token) <= high:
        return (int(token),)
    if re.fullmatch(r"\*/[0-9]{1,2}", token) and 1 <= int(token[2:]) <= high - low + 1:
        return tuple(range(low, high + 1, int(token[2:])))
    raise ConfigurationError("cron 字段超出范围或语法不支持")


@dataclass(frozen=True)
class _Cron:
    minutes: tuple[int, ...]
    hours: tuple[int, ...]
    days: tuple[int, ...]
    months: tuple[int, ...]
    weekdays: tuple[int, ...]

    @classmethod
    def parse(cls, expression: str) -> _Cron:
        if not isinstance(expression, str) or len(expression) > 64 or len(expression.split()) != 5:
            raise ConfigurationError("需要 UTC 五字段 cron")
        minute, hour, day, month, weekday = expression.split()
        if day != "*" and weekday != "*":
            raise ConfigurationError("日期和星期至少一项必须为 *")
        rule = cls(
            _field(minute, 0, 59),
            _field(hour, 0, 23),
            _field(day, 1, 31),
            _field(month, 1, 12),
            _field(weekday, 0, 6),
        )
        if all(rule.days[0] > monthrange(2000, m)[1] for m in rule.months):
            raise ConfigurationError("cron 日期不存在")
        return rule

    def next_ms(self, now: int) -> int:
        """严格晚于 now 的下一个 UTC 整分钟。跨世纪的闰日间隔最长八年。"""
        today = datetime.fromtimestamp(now // 1000, UTC).date()
        for offset in range(8 * 366 + 1):
            date = today + timedelta(days=offset)
            if (
                date.month not in self.months
                or date.day not in self.days
                or (date.weekday() + 1) % 7 not in self.weekdays
            ):
                continue
            midnight = (now // 86400000 + offset) * 86400000
            for hour in self.hours:
                for minute in self.minutes:
                    candidate = midnight + (hour * 60 + minute) * 60000
                    if candidate > now:
                        return candidate
        raise ConfigurationError("找不到可用的 cron 日期")


@dataclass(frozen=True)
class _Schedule:
    id: str
    key: str
    signature: str
    payload: str
    interval_ms: int
    cron: _Cron | None
    overlap: str


_READ = """
local t = redis.call('TIME')
local state = redis.call('HMGET', KEYS[1], 'signature', 'next', 'last')
return {t[1]*1000 + math.floor(t[2]/1000), unpack(state)}
"""

# 同槽校验读取的游标与旧 job，再将投递和游标推进作为同一次写入。
# 超时后重复执行、并发实例或进程重启均从持久游标继续。
_ADVANCE = (
    _scripts.COMMON
    + """
local schedule, previous = KEYS[9], KEYS[10]
local sid, signature, due, last, interval, next_cron, overlap, id, body, limit = unpack(ARGV)
local state = redis.call('HMGET', schedule, 'signature', 'next', 'last')
if state[1] and state[1] ~= signature then return 'conflict' end
if (state[2] or '') ~= due or (state[3] or '') ~= last then return 'stale' end
local step = tonumber(interval)
local following = tonumber(next_cron)
if step > 0 then
    local anchor = tonumber(due) or now
    following = anchor + (math.floor((now - anchor) / step) + 1) * step
end
if due == '' then
    redis.call('HSET', schedule, 'signature', signature, 'next', following)
    return 'initialized'
end
if now < tonumber(due) or following <= now then return 'stale' end
if overlap == 'skip' and last ~= '' then
    local status = redis.call('HGET', previous, 'status')
    if status and status ~= 'succeeded' and status ~= 'failed' and status ~= 'cancelled' then
        redis.call('HSET', schedule, 'next', following)
        return 'skipped'
    end
end
if redis.call('XLEN', ready) + redis.call('ZCARD', scheduled) >= tonumber(limit) then
    return 'full'
end
if redis.call('EXISTS', job) == 1 then return 'stale' end
queue(id, 1)
redis.call('HSET', job, 'v', 1, 'body', body, 'created', now, 'parent', '',
    'attempt', 0, 'fence', 0, 'lost', 0, 'idem', '', 'occurrence', sid .. ':' .. due)
redis.call('HSET', schedule, 'next', following, 'last', id)
return id
"""
)


class Scheduler:
    """每个实例独立注册相同配置，允许多进程竞争。应用连接由调用方关闭。"""

    def __init__(self, app: Runrill, *, poll_interval: float = 0.25) -> None:
        self.app = app
        self.poll_interval = positive(poll_interval)
        self._schedules: dict[str, _Schedule] = {}
        self._stop = asyncio.Event()

    def add(
        self,
        schedule_id: str,
        name: str,
        args: Sequence[Any] = (),
        kwargs: Mapping[str, Any] | None = None,
        *,
        interval: float | None = None,
        cron: str | None = None,
        overlap: Literal["skip", "allow"] = "skip",
    ) -> None:
        """注册间隔（秒）或 UTC cron，首次运行从下一时刻开始，错过的合并成一次。

        cron 分、时、日、月、周（周日 0）支持 *、整数、从字段起点开始的 */n。
        日和周不可同时限制。默认上次任务未终结时跳过该次，allow 允许重叠。
        配置和任务参数绑定到稳定 ID，修改需更换 ID 并停用旧调度。
        """
        identifier(schedule_id)
        if schedule_id in self._schedules or overlap not in ("skip", "allow"):
            raise ConfigurationError("重复调度 ID 或重叠策略无效")
        if (interval is None) == (cron is None):
            raise ConfigurationError("interval 与 cron 必须二选一")
        rule = _Cron.parse(cron) if cron is not None else None
        step = max(1, round(positive(interval) * 1000)) if interval is not None else 0
        body = {"name": name, "args": list(args), "kwargs": dict(kwargs or {})}
        self.app._resolve(body)
        payload = encode(body)
        options = encode([1, step, " ".join(cron.split()) if cron else None, overlap])
        signature = sha256((options + payload).encode()).hexdigest()
        route = self.app.route
        key = route.prefix(route.parse(route.new_id(schedule_id))) + "schedule:" + schedule_id
        self._schedules[schedule_id] = _Schedule(
            schedule_id, key, signature, payload, step, rule, overlap
        )

    async def _tick(self, entry: _Schedule) -> None:
        db = await self.app._db()
        now, signature, due, last = await db.eval(_READ, 1, entry.key)
        if signature is not None and signature != entry.signature.encode():
            raise ConfigurationError("已有调度 ID 绑定了不同配置")
        if (signature is None) != (due is None) or (due is not None and not due.isdigit()):
            raise ConfigurationError("调度游标无效")
        if due and int(due) > now:
            return
        job_id = self.app.route.new_id(entry.id)
        previous = last.decode() if last else job_id
        if self.app.route.parse(previous) != self.app.route.parse(job_id):
            raise ConfigurationError("调度记录跨分区")
        keys = [*self.app._keys(job_id), entry.key, self.app._keys(previous)[1]]
        next_cron = entry.cron.next_ms(now) if entry.cron else 0
        result = await db.eval(
            _ADVANCE,
            len(keys),
            *keys,
            entry.id,
            entry.signature,
            due or b"",
            last or b"",
            entry.interval_ms,
            next_cron,
            entry.overlap,
            job_id,
            entry.payload,
            self.app.max_pending,
        )
        if result == b"conflict":
            raise ConfigurationError("已有调度 ID 绑定了不同配置")
        if result == b"full":
            logger.warning("调度分区已满，保留游标")

    async def run(self) -> None:
        """运行至 stop。断线或积压期间不丢弃尚未提交的到期游标。"""
        await self.app.start()
        while not self._stop.is_set():
            for entry in tuple(self._schedules.values()):
                if self._stop.is_set():
                    return
                try:
                    await self._tick(entry)
                except (
                    RedisConnectionError,
                    RedisTimeoutError,
                    ClusterDownError,
                    RedisClusterException,
                    TryAgainError,
                    OSError,
                ):
                    logger.warning("调度连接中断，将重新读取游标")
            try:
                await asyncio.wait_for(self._stop.wait(), self.poll_interval)
            except TimeoutError:
                pass

    def stop(self) -> None:
        self._stop.set()
