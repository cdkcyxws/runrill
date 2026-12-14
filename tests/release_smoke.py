"""在临时虚拟环境单独安装 wheel 和源码包，运行随包示例及命令行。"""

import argparse
import ast
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from failover import checked_container
from package_check import ROOT, check, require


def smoke(artifact: Path, version: str) -> None:
    env = dict(os.environ, PYTHONUTF8="1", RUNRILL_REDIS_URL="redis://127.0.0.1:16379")
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV"):
        env.pop(key, None)
    with tempfile.TemporaryDirectory(prefix="runrill-smoke-") as tmp:
        work = Path(tmp)
        env_path = work / "env"
        tools = env_path / ("Scripts" if os.name == "nt" else "bin")
        cli = tools / ("runrill.exe" if os.name == "nt" else "runrill")
        python = tools / ("python.exe" if os.name == "nt" else "python")

        def run(*args: str | Path) -> str:
            return subprocess.run(
                args,
                cwd=work,
                env=env,
                check=True,
                timeout=120,
                stdout=subprocess.PIPE,
                encoding="utf-8",
            ).stdout.strip()

        run("uv", "venv", "--python", version, env_path)
        run("uv", "pip", "install", "--python", python, artifact)
        run("uv", "pip", "check", "--python", python)
        probe = """import pathlib,sys,runrill,redis
from importlib import metadata
root=pathlib.Path(runrill.__file__)
assert root.is_relative_to(sys.prefix)
assert root.with_name('py.typed').is_file()
print(metadata.version("runrill"),sys.version.split()[0],redis.__version__)"""
        print(artifact.name, run(python, "-I", "-X", "utf8", "-c", probe))
        require("worker" in run(cli, "--help"), "命令行入口不可用")
        require(
            "scheduler" in run(python, "-I", "-X", "utf8", "-m", "runrill", "--help"),
            "模块入口不可用",
        )
        for name in ("quickstart.py", "jobs.py"):
            shutil.copyfile(ROOT / "examples" / name, work / name)
        lines = run(python, "-I", "-X", "utf8", "quickstart.py").splitlines()
        require(
            len(lines) == 3 and ast.literal_eval(lines[-1]) == {"total": 3, "unique": 2},
            "进度示例结果不正确",
        )
        stop = work / "stop"
        with subprocess.Popen(
            [cli, "worker", "jobs:app", "--app-dir", work, "--stop-file", stop],
            cwd=work,
            env=env,
            stdout=subprocess.PIPE,
            encoding="utf-8",
        ) as proc:
            try:
                rows = run(python, "-I", "-X", "utf8", "jobs.py").splitlines()
                require(ast.literal_eval(rows[-1]) == {"count": 3, "sum": 42}, "独立进程结果不正确")
                status = json.loads(run(cli, "status", "jobs:app", rows[0], "--app-dir", work))
                require(status == {"job_id": rows[0], "status": "succeeded"}, "命令行查询异常")
            finally:
                stop.touch()
                try:
                    events, _ = proc.communicate(timeout=25)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=10)
                    raise
            require(
                proc.returncode == 0
                and [json.loads(x)["event"] for x in events.splitlines()] == ["started", "stopped"],
                "Worker 未正常退出",
            )
        print("安装、依赖、导入、进度、跨进程任务与命令行通过")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python", default=f"{sys.version_info.major}.{sys.version_info.minor}")
    args = parser.parse_args()
    checked_container()
    check(ROOT / "dist")
    for pattern in ("*.whl", "*.tar.gz"):
        (path,) = (ROOT / "dist").glob("runrill-" + pattern)
        smoke(path, args.python)
