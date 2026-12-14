"""连接配置与资源所有权。真实测试使用本机隔离的 Redis 进程。"""

import asyncio
import os
from typing import Any
from uuid import uuid4

import pytest
from redis.asyncio import Redis

from runrill._connection import Connection
from runrill._model import ConfigurationError

SINGLE = "redis://127.0.0.1:16379/0"
CLUSTER = "redis://127.0.0.1:17300/0"
SENTINELS = [("127.0.0.1", port) for port in range(26380, 26383)]
lab = pytest.mark.skipif(os.getenv("RUNRILL_LAB") != "1", reason="需要本机 Redis 测试环境")


@pytest.mark.parametrize(
    ("url", "kwargs"),
    [
        ("redis://127.0.0.1:17300/1", {"cluster": True}),
        (CLUSTER + "?db=1", {"cluster": True}),
        (CLUSTER + "?read_from_replicas=1", {"cluster": True}),
        (SINGLE + "?decode_responses=true", {}),
        (SINGLE, {"redis_options": {"protocol": 3}}),
        (SINGLE, {"redis_options": {"socket_timeout": float("nan")}}),
        (SINGLE, {"sentinels": SENTINELS}),
        (SINGLE, {"sentinels": SENTINELS, "service_name": "runrill", "cluster": True}),
        (SINGLE, {"sentinel_options": {"ssl": True}}),
        (SINGLE, {"client": object()}),
    ],
)
def test_invalid_connection(url: str, kwargs: dict[str, Any]) -> None:
    with pytest.raises(ConfigurationError):
        Connection(url, **kwargs)


@lab
@pytest.mark.parametrize(
    ("url", "kwargs"),
    [
        (SINGLE, {}),
        ("redis://127.0.0.1:1/0", {"sentinels": SENTINELS, "service_name": "runrill"}),
        (CLUSTER, {"cluster": True}),
    ],
    ids=["standalone", "sentinel", "cluster"],
)
async def test_reopen_and_share(url: str, kwargs: dict[str, Any]) -> None:
    connection = Connection(url, **kwargs)
    key = f"test:{{{uuid4().hex}}}"
    try:
        first, second = await asyncio.gather(connection.connect(), connection.connect())
        assert first is second
        assert await first.set(key, "确认", ex=60)
        assert await second.get(key) == "确认".encode()
        await connection.aclose()
        await connection.aclose()
        reopened = await connection.connect()
        assert reopened is not first
        assert await reopened.delete(key) == 1
    finally:
        await connection.aclose()


@lab
async def test_caller_owns_borrowed_client() -> None:
    async with Redis.from_url(SINGLE, protocol=2, single_connection_client=True) as client:
        connection = Connection(SINGLE, client=client)
        assert await connection.connect() is client
        client_id = await client.client_id()
        await connection.aclose()
        assert await client.client_id() == client_id
