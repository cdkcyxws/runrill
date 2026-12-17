from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest
from redis.asyncio.sentinel import MasterNotFoundError
from redis.exceptions import (
    AuthenticationError,
    AuthorizationError,
    NoPermissionError,
    RedisClusterException,
)
from redis.exceptions import ConnectionError as RedisConnectionError

import runrill
from runrill import ConfigurationError, Runrill, Scheduler, TaskContext
from runrill._connection import _PrimarySentinel


@pytest.mark.parametrize(
    "suffix",
    [
        "/no_db",
        "/1/2",
        "/-1",
        "//1",
        "/1/",
        "/1%2F2",
        "/no_db?db=0",
        "/1\n2",
        "/1\r2",
        "/1\t2",
        "/0#\x00",
        "/1?db=",
        "/1?db",
        "/1?db=1_2",
        "/?db=-1",
        "/?db=%2B1",
        "/?db=%201",
        "/?db=١",
        "/?db=1&db=2",
        "/?db=1&%64b=1",
        "/?db=&db=2",
    ],
)
def test_invalid_database_url(suffix):
    with pytest.raises(ConfigurationError) as exc:
        Runrill(f"redis://someone:secret@127.0.0.1{suffix}")
    assert "secret" not in str(exc.value)


@pytest.mark.parametrize(
    ("suffix", "db"),
    [("", 3), ("/", 3), ("/2", 2), ("/0?db=2", 2), ("/%32", 2), ("/1?db=%30%32", 2)],
)
def test_valid_database_url(suffix, db):
    app = Runrill(f"rediss://someone:a%2Fb@[::1]:6380{suffix}", redis_options={"db": 3})
    assert app._connection._data["db"] == db
    assert app._connection._data["ssl"] is True
    assert app._connection._data["password"] == "a/b"


@pytest.mark.parametrize("suffix", ["/0?db=1", "/1?db=0"])
def test_cluster_rejects_conflicting_database_selection(suffix):
    with pytest.raises(ConfigurationError, match="DB 0"):
        Runrill("redis://127.0.0.1" + suffix, cluster=True)


def test_postponed_context_annotations():
    app = Runrill()

    @app.task()
    async def annotated(ctx: TaskContext):
        return ctx.attempt

    @app.task()
    async def quoted(ctx: "TaskContext", value: int):  # noqa: UP037
        return ctx.attempt + value

    @app.task()
    async def qualified(ctx: "runrill.TaskContext"):  # noqa: UP037
        return ctx.attempt

    @app.task(context=False)
    async def disabled(ctx: "TaskContext"):  # noqa: UP037
        return ctx

    @app.task(context=True)
    async def enabled(ctx):
        return ctx.attempt

    @app.task()
    async def expression(ctx: "TaskContext()"):  # noqa: UP037
        return ctx

    assert all(task.context for task in (annotated, quoted, qualified, enabled))
    assert not disabled.context
    assert not expression.context
    quoted._bind([1], {})
    with pytest.raises(TypeError, match="首个位置参数"):

        @app.task()
        async def misplaced(value: int, ctx: "TaskContext"):  # noqa: UP037
            return value + ctx.attempt


async def test_sentinel_tries_other_nodes_after_access_error(monkeypatch):
    nodes = [("localhost", 26380), ("localhost", 26381)]
    async with _PrimarySentinel(nodes, force_master_ip="127.0.0.1") as sentinel:
        first, second = sentinel.sentinels
        monkeypatch.setattr(first, "sentinel_masters", AsyncMock(side_effect=AuthenticationError()))
        master = {
            "is_master": True,
            "is_sdown": False,
            "is_odown": False,
            "num-other-sentinels": 1,
            "ip": "localhost",
            "port": 6379,
        }
        monkeypatch.setattr(second, "sentinel_masters", AsyncMock(return_value={"svc": master}))
        assert await sentinel.discover_master("svc") == ("127.0.0.1", 6379)
        assert sentinel.sentinels == [second, first]
        with pytest.raises(MasterNotFoundError):
            await sentinel.discover_master("unknown")
        monkeypatch.setattr(
            second, "sentinel_masters", AsyncMock(side_effect=RedisConnectionError())
        )
        with pytest.raises(AuthenticationError):
            await sentinel.discover_master("svc")


def _cluster_permission_error():
    try:
        try:
            raise NoPermissionError("CLUSTER SLOTS")
        except NoPermissionError:
            raise RedisClusterException("Cluster mode is not enabled on this node")  # noqa: B904
    except RedisClusterException as original:
        try:
            raise RedisClusterException("No reachable node") from original
        except RedisClusterException as wrapped:
            return wrapped


@pytest.mark.parametrize("method", ["result", "watch"])
@pytest.mark.parametrize("first_connection", [True, False])
@pytest.mark.parametrize(
    "error_factory", [AuthenticationError, AuthorizationError, _cluster_permission_error]
)
async def test_wait_propagates_access_error(monkeypatch, method, first_connection, error_factory):
    app = Runrill()
    error = error_factory()
    client = AsyncMock()
    client.hmget.side_effect = error
    db = AsyncMock(side_effect=error) if first_connection else AsyncMock(return_value=client)
    monkeypatch.setattr(app, "_db", db)
    job = app.get_job(app.route.new_id())
    async with asyncio.timeout(1):
        with pytest.raises(type(error)) as exc:
            if method == "result":
                await job.result()
            else:
                await anext(job.watch())
    assert exc.value is error
    db.assert_awaited_once()


@pytest.mark.parametrize("method", ["result", "watch"])
async def test_wait_recovers_from_initial_disconnect(monkeypatch, method):
    app = Runrill()
    client = AsyncMock()
    client.hmget.return_value = (
        [b"1", b"succeeded", b"42"] if method == "result" else [b"1", b"succeeded", b"0", None]
    )
    db = AsyncMock(side_effect=[RedisConnectionError(), client])
    monkeypatch.setattr(app, "_db", db)
    job = app.get_job(app.route.new_id())
    async with asyncio.timeout(1):
        if method == "result":
            assert await job.result() == 42
        else:
            assert [update async for update in job.watch()] == []


async def test_scheduler_retries_disconnect_and_propagates_access_error(monkeypatch):
    app = Runrill()
    scheduler = Scheduler(app, poll_interval=0.01)

    @app.task()
    async def example():
        pass

    scheduler.add("example", "example", interval=1)
    monkeypatch.setattr(app, "start", AsyncMock())
    tick = AsyncMock(side_effect=[RedisConnectionError(), AuthorizationError()])
    monkeypatch.setattr(scheduler, "_tick", tick)
    async with asyncio.timeout(1):
        with pytest.raises(AuthorizationError):
            await scheduler.run()
    assert tick.await_count == 2
