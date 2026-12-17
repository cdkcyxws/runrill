"""在隔离 Redis 上从空目录运行双语 README，可选验收 Wiki 教程。"""

import argparse
import ast
import os
import re
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, sleep
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]


def copy_example(page, target):
    source = page.read_text(encoding="utf-8")
    blocks = re.findall(r"^```python\n(.*?)^```$", source, flags=re.MULTILINE | re.DOTALL)
    assert len(blocks) == 1, f"{page.name} 应包含一段可独立运行的 Python 示例"
    target.write_text(blocks[0], encoding="utf-8")


def run_script(python, script, env):
    completed = subprocess.run(
        [python, "-X", "utf8", script.name],
        cwd=script.parent,
        env=env,
        capture_output=True,
        encoding="utf-8",
        timeout=30,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    return completed.stdout.splitlines()


def wait_line(log, process, expected):
    deadline = monotonic() + 15
    while monotonic() < deadline:
        output = log.read_text(encoding="utf-8")
        if expected(output.splitlines()):
            return
        if process.poll() is not None:
            break
        sleep(0.05)
    raise AssertionError(f"{log.name} 缺少预期输出：{output}")


@contextmanager
def service(python, directory, env, role, target, *args):
    log = directory / f"{role}.log"
    stop = directory / f"{role}.stop"
    with log.open("w", encoding="utf-8") as out:
        command = [
            python,
            "-X",
            "utf8",
            "-m",
            "runrill",
            role,
            target,
            *args,
            "--stop-file",
            str(stop),
        ]
        with subprocess.Popen(
            command, cwd=directory, env=env, stdout=out, stderr=subprocess.STDOUT
        ) as process:
            try:
                wait_line(log, process, lambda lines: any('"started"' in line for line in lines))
                yield log, process
            finally:
                stop.touch()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
                    raise
                assert process.returncode == 0, log.read_text(encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wiki", type=Path, help="可选的 Wiki 检出目录")
    parser.add_argument(
        "--python", type=Path, default=Path(sys.executable), help="示例使用的解释器"
    )
    args = parser.parse_args()
    if os.getenv("RUNRILL_LAB") != "1":
        parser.error("需要启动本机隔离 Redis 并设置 RUNRILL_LAB=1")
    python = str(args.python.resolve(strict=True))
    env = dict(os.environ, RUNRILL_REDIS_URL="redis://127.0.0.1:16379/0")
    env.pop("PYTHONPATH", None)
    for name in ("README.md", "README.zh-CN.md"):
        with TemporaryDirectory() as temp:
            demo = Path(temp) / "demo.py"
            copy_example(ROOT / name, demo)
            assert run_script(python, demo, env) == ["25%", "100%", "42"]
            print(f"{name}：25%、100%、42", flush=True)
    if args.wiki is None:
        return
    for suffix in ("", "-zh"):
        with TemporaryDirectory() as temp:
            directory = Path(temp)
            for title, filename, expected in (
                ("Quickstart", "quick.py", ["queued", "42"]),
                ("Advanced", "recovery.py", ["conflict", "cancelled", "handler_error 2", "42"]),
            ):
                page = args.wiki / f"{title}{suffix}.md"
                script = directory / filename
                copy_example(page, script)
                assert run_script(python, script, env) == expected
                print(f"{page.name}：通过", flush=True)
            page = args.wiki / f"Tutorial{suffix}.md"
            demo = directory / "demo.py"
            copy_example(page, demo)
            demo_env = dict(env, RUNRILL_DEMO_NAMESPACE=f"wiki_{uuid4().hex}")
            with service(
                python, directory, demo_env, "worker", "demo:queue", "--concurrency", "4"
            ) as (
                log,
                worker,
            ):
                output = run_script(python, demo, demo_env)
                assert output[0].startswith("reports.")
                assert output[1:3] == ["1 25 input", "2 100 done"]
                assert ast.literal_eval(output[3]) == {"rice": 1, "tea": 2}
                assert output[4:] == ["succeeded"]
                with service(python, directory, demo_env, "scheduler", "demo:clock"):
                    wait_line(log, worker, lambda lines: "tick" in lines)
            print(f"{page.name}：跨进程任务、进度与周期调度通过", flush=True)


if __name__ == "__main__":
    main()
