import math

import pytest
from redis.cluster import key_slot

from runrill import ConfigurationError, InvalidPayload, Runrill, TaskContext
from runrill._model import Route, decode, encode


def test_routing():
    route = Route("alpha", "q", 8)
    assert route.parse(route.new_id("abc")) == 5
    assert len({key_slot(route.prefix(p).encode()) for p in range(8)}) == 8
    app = Runrill()
    keys = app._keys(app.route.new_id())
    assert len({key_slot(k.encode()) for k in keys}) == 1
    with pytest.raises(ConfigurationError):
        Runrill(namespace="{a}")
    with pytest.raises(ValueError):
        app.get_job(route.new_id())


@pytest.mark.parametrize("item", [math.inf, math.nan, {1: 2}, (1,), b"x", "好" * 100000, "\ud800"])
def test_strict_json(item):
    with pytest.raises(InvalidPayload):
        encode(item)
    with pytest.raises(InvalidPayload):
        decode(b"[1e999]")


async def test_registration():
    app = Runrill()
    with pytest.raises(TypeError):
        app.task()(lambda: 3)

    @app.task()
    async def f(x):
        return x

    with pytest.raises(TypeError):
        await f.enqueue()
    with pytest.raises(InvalidPayload):
        await app.enqueue("unknown")
    with pytest.raises(ConfigurationError):
        app.task()(f.fn)

    async def bad(x, ctx: TaskContext):
        pass

    with pytest.raises(TypeError):
        app.task()(bad)
