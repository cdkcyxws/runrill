from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from hashlib import sha256
from typing import Any
from uuid import uuid4


class RunrillError(Exception):
    """任务队列错误。"""


class JobNotFound(RunrillError):
    """任务不存在或已过保留期。"""


class JobCancelled(RunrillError):
    """任务取消后无法获取结果。"""


class LeaseLost(RunrillError):
    """已失去写入权限。"""


class JobFailed(RunrillError):
    """任务执行失败，仅包含脱敏的原因代码。"""


class InvalidPayload(RunrillError, ValueError):
    """数据不符合 JSON 或大小限制。"""


class ConfigurationError(RunrillError, ValueError):
    """队列配置不兼容。"""


class IdempotencyConflict(RunrillError):
    """同一幂等键对应不同请求。"""


class QueueFull(RunrillError):
    """分区达到积压限制。"""


@dataclass(frozen=True)
class EnqueueOptions:
    idempotency_key: str | None = None
    delay: float | None = None
    run_at: datetime | None = None

    def timing(self) -> tuple[int, int]:
        if self.run_at is not None:
            if (
                not isinstance(self.run_at, datetime)
                or self.delay is not None
                or self.run_at.utcoffset() is None
            ):
                raise ValueError("run_at 需要时区且不可与 delay 共用")
            delta = self.run_at - datetime(1970, 1, 1, tzinfo=UTC)
            return (delta.days * 86400 + delta.seconds) * 1000 + (
                delta.microseconds + 999
            ) // 1000, 0
        if self.delay is None or (type(self.delay) in (int, float) and self.delay == 0):
            return 0, 1
        return math.ceil(positive(self.delay) * 1000), 1


@dataclass(frozen=True)
class Progress:
    revision: int
    attempt: int
    percent: float
    message: str
    stage: str


class Status(StrEnum):
    SCHEDULED = "scheduled"
    RETRY_WAIT = "retry_wait"
    CANCELLED = "cancelled"
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


def identifier(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", value):
        raise ConfigurationError("标识符仅允许 1–64 个字母、数字、下划线或短横线")
    return value


def positive(value: float) -> float:
    if type(value) not in (int, float) or not 0 < value <= 315360000:
        raise ValueError("需要正数且不超过十年")
    return value


def _validate(value: Any, depth: int = 0) -> None:
    if depth > 32:
        raise InvalidPayload("嵌套过深")
    if type(value) is dict:
        for key, child in value.items():
            if type(key) is not str:
                raise InvalidPayload("对象的键必须为字符串")
            _validate(child, depth + 1)
    elif type(value) is list:
        for child in value:
            _validate(child, depth + 1)
    elif value is not None and type(value) not in (str, int, float, bool):
        raise InvalidPayload("仅支持 JSON 值")
    elif type(value) is float and not math.isfinite(value):
        raise InvalidPayload("禁止非有限数")


def encode(value: Any) -> str:
    try:
        _validate(value)
        data = json.dumps(
            value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, allow_nan=False
        )
        if len(data.encode()) <= 262144:
            return data
    except (ValueError, RecursionError, OverflowError):
        pass
    raise InvalidPayload("需要有效且不超过 256 KiB 的 JSON 数据")


def decode(data: bytes) -> Any:
    if len(data) <= 262144:
        try:
            result = json.loads(data.decode("utf-8"))
            encode(result)
            return result
        except (ValueError, RecursionError, OverflowError):
            pass
    raise InvalidPayload("无效的 JSON 数据")


@dataclass(frozen=True)
class Route:
    namespace: str
    queue: str
    partitions: int

    def __post_init__(self) -> None:
        identifier(self.namespace)
        identifier(self.queue)
        if type(self.partitions) is not int or not 1 <= self.partitions <= 256:
            raise ConfigurationError("分区数必须为 1–256")

    def prefix(self, partition: int) -> str:
        return f"rr:{{{self.namespace}|{self.queue}|{partition}}}:"

    def new_id(self, key: str | None = None) -> str:
        nonce = uuid4().hex
        digest = sha256((key or nonce).encode()).digest()
        partition = int.from_bytes(digest, "big") % self.partitions
        return f"{self.queue}.{partition}.{nonce}"

    def parse(self, job_id: str) -> int:
        match = re.fullmatch(r"([A-Za-z0-9_-]+)\.(0|[1-9][0-9]{0,2})\.([a-f0-9]{32})", job_id)
        if not match or match[1] != self.queue or int(match[2]) >= self.partitions:
            raise ValueError("任务编号与队列不符")
        return int(match[2])
