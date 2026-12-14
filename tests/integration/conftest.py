import os
from uuid import uuid4

import pytest

from runrill import Runrill

MODES = {
    "standalone": {"url": "redis://127.0.0.1:16379"},
    "sentinel": {
        "sentinels": [("127.0.0.1", p) for p in range(26380, 26383)],
        "service_name": "runrill",
    },
    "cluster": {"url": "redis://127.0.0.1:17300/0", "cluster": True},
}


@pytest.fixture(autouse=True)
def real_lab():
    if os.getenv("RUNRILL_LAB") != "1":
        pytest.skip("请先启动隔离环境并设置 RUNRILL_LAB=1")


@pytest.fixture(params=MODES)
def mode(request):
    return MODES[request.param]


@pytest.fixture
async def app(mode):
    async with Runrill(namespace=uuid4().hex, **mode) as instance:
        yield instance
