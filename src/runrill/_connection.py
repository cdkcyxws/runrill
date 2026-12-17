"""原生异步 Redis 连接，数据节点与 Sentinel 分别配置认证和 TLS。"""

from __future__ import annotations

import asyncio
import math
import re
from collections.abc import Mapping, Sequence
from contextlib import AsyncExitStack
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from redis.asyncio import Redis, RedisCluster
from redis.asyncio.connection import SSLConnection, parse_url
from redis.asyncio.retry import Retry
from redis.asyncio.sentinel import MasterNotFoundError, Sentinel
from redis.backoff import NoBackoff
from redis.exceptions import (
    AuthenticationError,
    AuthorizationError,
    ClusterDownError,
    NoPermissionError,
    RedisClusterException,
    ResponseError,
    TryAgainError,
)
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from ._model import ConfigurationError

_ACCESS_ERRORS = (AuthenticationError, AuthorizationError, NoPermissionError)
REDIS_RETRY_ERRORS = (
    RedisConnectionError,
    RedisTimeoutError,
    ClusterDownError,
    TryAgainError,
    RedisClusterException,
)


def is_redis_access_error(error: BaseException) -> bool:
    # redis-py 包装 Cluster 发现错误，ACL 拒绝可能在内层隐式异常链上。
    seen: set[int] = set()
    while isinstance(error, RedisClusterException) and id(error) not in seen:
        seen.add(id(error))
        cause = error.__cause__
        if cause is None and not error.__suppress_context__:
            cause = error.__context__
        if cause is None:
            break
        error = cause
    # Redis 把 Lua 内部 ACL 拒绝编码为 ERR，redis-py 将其解析为 ResponseError。
    return isinstance(error, _ACCESS_ERRORS) or (
        isinstance(error, ResponseError)
        and re.match(
            r"ACL failure in script: (?:User .+ has no permissions to run the '[^']+' command"
            r"|No permissions to access a (?:key|channel))(?: script: |$)",
            str(error),
        )
        is not None
    )


class _PrimarySentinel(Sentinel):
    async def discover_master(self, service_name: str) -> tuple[str, int]:
        # 保留发现节点返回的认证错误。redis-py 会将其转成 MasterNotFoundError 文本。
        access_error: BaseException | None = None
        answered = False
        for index, sentinel in enumerate(self.sentinels):
            try:
                masters = await sentinel.sentinel_masters()
            except _ACCESS_ERRORS as exc:
                access_error = exc
                continue
            except (RedisConnectionError, RedisTimeoutError, ResponseError):
                continue
            if not isinstance(masters, dict):
                raise ConfigurationError("Sentinel 返回了不兼容的主节点信息")
            answered = True
            state = masters.get(service_name)
            if state and self.check_master_state(state, service_name):
                self.sentinels[0], self.sentinels[index] = sentinel, self.sentinels[0]
                forced_host = self._force_master_ip
                host: str = forced_host if forced_host is not None else state["ip"]
                port: int = state["port"]
                return host, port
        if not answered and access_error is not None:
            raise access_error
        raise MasterNotFoundError(f"No master found for {service_name!r}")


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
            if not isinstance(url, str) or re.search(r"[\x00-\x1f\x7f-\x9f]", url):
                raise ValueError
            location = urlsplit(url)
            query_db = parse_qs(location.query, keep_blank_values=True).get("db", [])
            if query_db and (len(query_db) != 1 or not re.fullmatch(r"[0-9]+", query_db[0])):
                raise ValueError
            path_db = 0
            if location.scheme in ("redis", "rediss") and location.path not in ("", "/"):
                path = unquote(location.path)
                if not re.fullmatch(r"/[0-9]+", path):
                    raise ValueError
                path_db = int(path[1:])
            parsed: dict[str, Any] = dict(parse_url(url))
        except (ValueError, TypeError):
            raise ConfigurationError("Redis URL 无效") from None
        if cluster and path_db != 0:
            raise ConfigurationError("Redis Cluster 仅支持 DB 0")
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
                        sentinel = _PrimarySentinel(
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
