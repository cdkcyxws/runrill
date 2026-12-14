"""对隔离的 Docker 环境执行发行工件测试，需先构建 wheel 并启动 tests/lab.py。"""

import argparse
import json
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from failover import checked_container

VERSIONS = ("3.11", "3.12", "3.13", "3.14", "3.15")
CLIENTS = ("8.1.0", "8.2.0")


def verify(pair):
    python, redis, full = pair
    env = dict(os.environ, RUNRILL_LAB="1", PYTHONUTF8="1")
    (wheel,) = Path("dist").glob("runrill-*.whl")
    command = [
        "uv",
        "run",
        "--isolated",
        "--no-project",
        "--python",
        python,
        "--with",
        str(wheel.resolve()),
        "--with",
        f"redis=={redis}",
        "--with",
        "pytest==9.2.0",
        "--with",
        "pytest-asyncio==1.5.0",
        "python",
        "-I",
        "-X",
        "utf8",
    ]
    probe = """import sys,redis,runrill,platform
assert "site-packages" in runrill.__file__
print(platform.python_version(),redis.__version__)"""
    versions = subprocess.check_output([*command, "-c", probe], env=env, encoding="utf-8").strip()
    assert versions.startswith(python + ".") and versions.endswith(" " + redis)
    tests = (
        []
        if full
        else [
            "tests/integration/test_basic.py",
            "tests/integration/test_connection.py",
            "tests/integration/test_state.py",
            "tests/integration/test_progress.py",
        ]
    )
    started = time.monotonic()
    proc = subprocess.run(
        [*command, "-m", "pytest", "-q", "-p", "no:cacheprovider", "--tb=short", *tests],
        check=False,
        capture_output=True,
        encoding="utf-8",
        timeout=600,
        env=env,
    )
    output = proc.stdout.strip()
    ok = proc.returncode == 0 and "passed" in output and "skipped" not in output
    print(
        json.dumps(
            {
                "versions": versions,
                "suite": "full" if full else "core",
                "seconds": round(time.monotonic() - started, 2),
                "ok": ok,
                "result": output.splitlines()[-1] if ok else output + proc.stderr,
            },
            ensure_ascii=False,
        ),
        flush=True,
    )
    return ok


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, choices=range(1, 6), default=3)
    parser.add_argument("--full", action="store_true", help="所有组合均运行完整测试")
    options = parser.parse_args()
    if not __debug__:
        raise RuntimeError("请启用断言")
    checked_container()
    pairs = [
        (p, r, options.full or (p, r) in {("3.11", "8.1.0"), ("3.14", "8.2.0"), ("3.15", "8.2.0")})
        for p in VERSIONS
        for r in CLIENTS
    ]
    with ThreadPoolExecutor(max_workers=options.jobs) as pool:
        results = list(pool.map(verify, pairs))
    raise SystemExit(0 if all(results) else 1)
