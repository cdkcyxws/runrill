"""按精确版本选取工件，并在独立解释器内检查安装来源。"""

import argparse
import json
import os
import platform
import re
import subprocess
import sys
import sysconfig
import tarfile
import tomllib
import zipfile
from dataclasses import dataclass
from email.parser import BytesParser
from hashlib import file_digest
from importlib import metadata
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import url2pathname

ROOT = Path(__file__).resolve().parents[1]


def project_version() -> str:
    return tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"][
        "version"
    ]


def add_artifact_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--artifact-dir", type=Path, default=ROOT / "dist")
    parser.add_argument("--expected-version", default=project_version())


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


@dataclass(frozen=True)
class Artifact:
    path: Path
    version: str
    digest: str

    def verify_digest(self) -> None:
        if sha256(self.path) != self.digest:
            raise ValueError(f"工件 SHA-256 不匹配：{self.path}")

    def probe_args(self) -> list[str]:
        return [str(Path(__file__).resolve()), str(self.path), self.version, self.digest]


def isolated_env(**settings: str) -> dict[str, str]:
    env = dict(os.environ, PYTHONUTF8="1", **settings)
    for key in ("PYTHONPATH", "PYTHONHOME", "VIRTUAL_ENV"):
        env.pop(key, None)
    return env


def install_wheel(
    artifact: Artifact,
    path: Path,
    version: str,
    *dependencies: str,
    env: dict[str, str],
) -> tuple[Path, dict[str, str]]:
    python = path / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    commands = (
        ["uv", "venv", "--python", version, str(path)],
        [
            "uv",
            "pip",
            "install",
            "--link-mode",
            "copy",
            "--python",
            str(python),
            str(artifact.path),
            *dependencies,
        ],
        ["uv", "pip", "check", "--python", str(python)],
    )
    for command in commands:
        subprocess.run(command, env=env, cwd=path.parent, check=True, timeout=120)
    evidence = json.loads(
        subprocess.check_output(
            [python, "-I", "-X", "utf8", *artifact.probe_args()],
            cwd=path.parent,
            env=env,
            encoding="utf-8",
            timeout=20,
        )
    )
    return python, evidence


def manifest_digests(directory: Path) -> dict[str, str] | None:
    manifest = directory / "SHA256SUMS"
    if not manifest.exists():
        return None
    digests = {}
    for line in manifest.read_text(encoding="utf-8-sig").splitlines():
        if not line.strip():
            continue
        match = re.fullmatch(r"([0-9a-fA-F]{64}) [ *]([^/\\]+)", line)
        if not match or match[2] in digests:
            raise ValueError(f"工件摘要清单含无效或重复条目：{manifest}")
        digests[match[2]] = match[1].lower()
    return digests


def members(path: Path, version: str) -> dict[str, bytes]:
    base = f"runrill-{version}"
    if path.suffix == ".whl":
        with zipfile.ZipFile(path) as archive:
            files = {
                member.filename: archive.read(member)
                for member in archive.infolist()
                if member.filename.startswith("runrill/") and not member.is_dir()
            }
            files["metadata"] = archive.read(f"{base}.dist-info/METADATA")
            return files
    with tarfile.open(path, "r:gz") as archive:
        prefix = f"{base}/src/"
        names = {
            member.name.removeprefix(prefix): member.name
            for member in archive.getmembers()
            if member.isfile() and member.name.startswith(prefix + "runrill/")
        }
        names["metadata"] = f"{base}/PKG-INFO"
        files = {}
        for name, archived in names.items():
            stream = archive.extractfile(archived)
            if stream is None:
                raise ValueError(f"源码包成员不可读：{archived}")
            with stream:
                files[name] = stream.read()
        return files


def select_artifact(directory: Path, version: str, *, sdist: bool = False) -> Artifact:
    if re.fullmatch(r"\d+\.\d+\.\d+(?:rc\d+)?", version, flags=re.ASCII) is None:
        raise ValueError(f"预期版本无效：{version}")
    base = f"runrill-{version}"
    wheel_name, sdist_name = f"{base}-py3-none-any.whl", f"{base}.tar.gz"
    directory = directory.resolve()
    path = directory / (sdist_name if sdist else wheel_name)
    if directory.is_dir():
        unexpected = sorted(
            entry.name
            for entry in directory.iterdir()
            if entry.name.casefold().startswith(("runrill-", "runrill_", "runrill."))
            and entry.name.casefold().endswith(
                (".whl", ".tar.gz", ".zip", ".tgz", ".tar", ".tar.bz2", ".tar.xz")
            )
            and entry.name not in {wheel_name, sdist_name}
        )
        if unexpected:
            raise ValueError(
                f"工件目录含预期版本 {version} 以外或命名无效的 Runrill 包：{unexpected}"
            )
    if not path.is_file():
        raise FileNotFoundError(f"找不到期望的发行工件：{path}")
    if (digests := manifest_digests(path.parent)) is not None:
        if path.name not in digests:
            raise ValueError(f"工件缺少 SHA-256 清单条目：{path}")
        digest = digests[path.name]
    else:
        digest = sha256(path)
    artifact = Artifact(path, version, digest)
    artifact.verify_digest()
    headers = BytesParser().parsebytes(members(path, version)["metadata"], headersonly=True)
    if headers.get_all("Name") != ["runrill"] or headers.get_all("Version") != [version]:
        raise ValueError(f"工件元数据与预期版本 {version} 不符：{path}")
    return artifact


def probe_installation(artifact: Artifact) -> dict[str, str]:
    import redis

    import runrill

    artifact.verify_digest()
    dist = metadata.distribution("runrill")
    origin = Path(runrill.__file__).resolve()
    path = Path(sysconfig.get_path("purelib")).resolve()
    direct_url = json.loads(dist.read_text("direct_url.json") or "{}")
    url = urlsplit(direct_url.get("url", ""))
    if (
        sys.prefix == sys.base_prefix
        or not path.is_relative_to(Path(sys.prefix).resolve())
        or origin != path / "runrill" / "__init__.py"
        or origin != Path(dist.locate_file("runrill/__init__.py")).resolve()
        or dist.version != artifact.version
        or url.scheme != "file"
        or url.netloc
        or Path(url2pathname(url.path)).resolve() != artifact.path
    ):
        raise ValueError(f"安装版本或导入来源不符：{dist.version}、{origin}、{url.geturl()}")
    for name, data in members(artifact.path, artifact.version).items():
        if name != "metadata" and (path / name).read_bytes() != data:
            raise ValueError(f"已安装文件与工件内容不符：{name}")
    if not origin.with_name("py.typed").is_file():
        raise ValueError(f"安装缺少类型标记：{origin.parent}")
    return {
        "runrill": dist.version,
        "python": platform.python_version(),
        "redis": redis.__version__,
        "import_path": str(origin),
        "executable": sys.executable,
        "artifact": str(artifact.path),
        "sha256": artifact.digest,
    }


if __name__ == "__main__":
    package, expected, digest = sys.argv[1:]
    print(
        json.dumps(
            probe_installation(Artifact(Path(package), expected, digest)), ensure_ascii=False
        )
    )
