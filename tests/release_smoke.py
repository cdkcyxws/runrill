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
from release_artifacts import (
    Artifact,
    add_artifact_arguments,
    isolated_env,
    project_version,
    select_artifact,
)


def smoke(artifact: Artifact, python_version: str) -> None:
    env = isolated_env(RUNRILL_REDIS_URL="redis://127.0.0.1:16379")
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

        run("uv", "venv", "--python", python_version, env_path)
        run("uv", "pip", "install", "--link-mode", "copy", "--python", python, artifact.path)
        run("uv", "pip", "check", "--python", python)
        print(run(python, "-I", "-X", "utf8", *artifact.probe_args()), flush=True)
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
        artifact.verify_digest()
        print("安装、依赖、导入、进度、跨进程任务与命令行通过", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python", default=f"{sys.version_info.major}.{sys.version_info.minor}")
    add_artifact_arguments(parser)
    args = parser.parse_args()
    require(args.expected_version == project_version(), "源码包验收要求预期版本与工作区一致")
    artifacts = [
        select_artifact(args.artifact_dir, args.expected_version, sdist=sdist)
        for sdist in (False, True)
    ]
    checked_container()
    check(args.artifact_dir)
    for artifact in artifacts:
        smoke(artifact, args.python)
