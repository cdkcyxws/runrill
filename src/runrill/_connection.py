"""原生异步 Redis 连接，数据节点与 Sentinel 分别配置认证和 TLS。"""

from __future__ import annotations

import asyncio
import math
from collections.abc import Mapping, Sequence
from contextlib import AsyncExitStack
from typing import Any

from redis.asyncio import Redis, RedisCluster
from redis.asyncio.connection import SSLConnection, parse_url
from redis.asyncio.retry import Retry
from redis.asyncio.sentinel import Sentinel
from redis.backoff import NoBackoff

from ._model import ConfigurationError


def _check_protocol(options: Mapping[str, Any]) -> None:
    if (
        options.get("protocol") != 2
        or options.get("decode_responses", False) is not False
        or options.get("legacy_responses", True) is not True
        or options.get("encoding", "utf-8") != "utf-8"
    ):
        raise ConfigurationError("Redis 需要 protocol=2、UTF-8 编码和未解码的字节响应")


def _options(overrides: Mapping[str, Any], *, cluster: bool = False) -> dict[str, Any]:
    # 不擅自重发响应丢失的命令。Cluster 内部仍会处理 MOVED / ASK。
    options: dict[str, Any] = {
        "socket_connect_timeout": 3,
        "socket_timeout": 5,
        "max_connections": 64,
        "retry": Retry(NoBackoff(), 0),
        "protocol": 2,
        **overrides,
    }
    _check_protocol(options)
    if cluster and options.get("db", 0) != 0:
        raise ConfigurationError("Redis Cluster 仅支持 DB 0")
    if {
        "connection_class",
        "connection_pool",
        "read_from_replicas",
        "load_balancing_strategy",
    } & options.keys():
        raise ConfigurationError("请使用主节点连接，通过 client 借用已有客户端")
    for name in ("socket_connect_timeout", "socket_timeout"):
        value = options[name]
        if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
            raise ConfigurationError("连接与命令超时需要有限正数")
    return options


def _check_client(client: Any) -> None:
    if not isinstance(client, (Redis, RedisCluster)):
        raise ConfigurationError("client 必须为 redis.asyncio.Redis 或 RedisCluster")
    if isinstance(client, RedisCluster):
        if client.read_from_replicas or client.load_balancing_strategy is not None:
            raise ConfigurationError("不支持从副本读取")
    elif not getattr(client.connection_pool, "is_master", True):
        raise ConfigurationError("不支持从副本读取")
    _check_protocol(
        client.connection_kwargs
        if isinstance(client, RedisCluster)
        else client.connection_pool.connection_kwargs
    )


class Connection:
    """缓存一个原生客户端。aclose 只回收本实例创建的资源。"""

    def __init__(
        self,
        url: str,
        *,
        cluster: bool = False,
        sentinels: Sequence[tuple[str, int]] | None = None,
        service_name: str | None = None,
        client: Any = None,
        redis_options: Mapping[str, Any] | None = None,
        sentinel_options: Mapping[str, Any] | None = None,
    ) -> None:
        self._lock = asyncio.Lock()
        self._resources = AsyncExitStack()
        self._current: Any = None
        self._borrowed = client
        self._cluster = cluster
        self._sentinels = tuple(sentinels or ())
        self._service = service_name
        if sentinels is not None:
            if cluster or not self._sentinels or not service_name:
                raise ConfigurationError("Sentinel 需提供节点和服务名，且不能与 Cluster 混用")
        elif service_name is not None or sentinel_options is not None:
            raise ConfigurationError("请提供 Sentinel 节点")
        if client is not None:
            if sentinels is not None or redis_options is not None or cluster:
                raise ConfigurationError("借用的客户端应自行配置连接")
            _check_client(client)
            return

        try:
            parsed: dict[str, Any] = dict(parse_url(url))
        except (ValueError, TypeError):
            raise ConfigurationError("Redis URL 无效") from None
        if parsed.get("connection_class") is SSLConnection:
            del parsed["connection_class"]
            parsed["ssl"] = True
        if self._sentinels:
            # 主节点地址只能由 Sentinel 决定，不向 Sentinel 转发业务认证信息。
            parsed.pop("host", None)
            parsed.pop("port", None)
        self._data = _options({**(redis_options or {}), **parsed}, cluster=cluster)
        self._discovery = _options(sentinel_options or {})

    async def connect(self) -> Any:
        async with self._lock:
            if self._current is not None:
                return self._current
            async with AsyncExitStack() as resources:
                client = self._borrowed
                if client is None:
                    if self._service is not None:
                        sentinel = Sentinel(
                            self._sentinels, sentinel_kwargs=self._discovery, **self._data
                        )
                        resources.push_async_callback(sentinel.aclose)
                        client = sentinel.master_for(self._service)
                    elif self._cluster:
                        client = RedisCluster(**self._data)
                    else:
                        client = Redis(**self._data)
                    resources.push_async_callback(client.aclose)
                await client.ping()
                self._resources = resources.pop_all()
                self._current = client
                return client

    async def aclose(self) -> None:
        async with self._lock:
            self._current = None
            await self._resources.aclose()
