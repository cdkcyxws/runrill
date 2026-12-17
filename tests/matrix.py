"""对隔离的 Docker 环境执行发行工件测试，需先构建 wheel 并启动 tests/lab.py。"""

import argparse
import json
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from failover import checked_container
from release_artifacts import (
    ROOT,
    Artifact,
    add_artifact_arguments,
    install_wheel,
    isolated_env,
    select_artifact,
)

VERSIONS = ("3.11", "3.12", "3.13", "3.14", "3.15")
CLIENTS = ("8.1.0", "8.2.0")


def verify(pair: tuple[str, str, bool], wheel: Artifact) -> bool:
    python, redis, full = pair
    env = isolated_env(RUNRILL_LAB="1")
    tests = (
        []
        if full
        else [
            "tests/integration/test_basic.py",
            "tests/integration/test_client_regressions.py",
            "tests/integration/test_connection.py",
            "tests/integration/test_state.py",
            "tests/integration/test_progress.py",
            "tests/integration/test_worker_rotation.py",
        ]
    )
    with tempfile.TemporaryDirectory(prefix="runrill-matrix-") as tmp:
        executable, installed = install_wheel(
            wheel,
            Path(tmp) / "env",
            python,
            f"redis=={redis}",
            "pytest==9.2.0",
            "pytest-asyncio==1.5.0",
            env=env,
        )
        if not installed["python"].startswith(python + ".") or installed["redis"] != redis:
            raise ValueError(f"Python 或 redis-py 版本不符：{installed}")
        started = time.monotonic()
        proc = subprocess.run(
            [
                executable,
                "-I",
                "-X",
                "utf8",
                "-m",
                "pytest",
                "-q",
                "-p",
                "no:cacheprovider",
                "--tb=short",
                *tests,
            ],
            check=False,
            cwd=ROOT,
            capture_output=True,
            encoding="utf-8",
            timeout=600,
            env=env,
        )
        elapsed = time.monotonic() - started
    wheel.verify_digest()
    output = proc.stdout.strip()
    ok = proc.returncode == 0 and "passed" in output and "skipped" not in output
    print(
        json.dumps(
            {
                "installation": installed,
                "suite": "full" if full else "core",
                "seconds": round(elapsed, 2),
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
    add_artifact_arguments(parser)
    options = parser.parse_args()
    if not __debug__:
        raise RuntimeError("请启用断言")
    wheel = select_artifact(options.artifact_dir, options.expected_version)
    checked_container()
    pairs = [
        (p, r, options.full or (p, r) in {("3.11", "8.1.0"), ("3.14", "8.2.0"), ("3.15", "8.2.0")})
        for p in VERSIONS
        for r in CLIENTS
    ]
    with ThreadPoolExecutor(max_workers=options.jobs) as pool:
        results = list(pool.map(lambda pair: verify(pair, wheel), pairs))
    raise SystemExit(0 if all(results) else 1)
