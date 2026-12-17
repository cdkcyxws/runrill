"""检查 uv build 生成的发行工件。在源码目录运行 uv run --locked python tests/package_check.py [dist]。"""

import argparse
import base64
import csv
import gzip
import io
import re
import stat
import tarfile
import tomllib
import zipfile
from collections import Counter
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import Path, PurePosixPath
from typing import Any

from markdown_it import MarkdownIt

ROOT = Path(__file__).resolve().parents[1]
SOURCES = {
    "runrill/__init__.py",
    "runrill/__main__.py",
    "runrill/_app.py",
    "runrill/_cli.py",
    "runrill/_connection.py",
    "runrill/_model.py",
    "runrill/_scheduler.py",
    "runrill/_scripts.py",
    "runrill/_worker.py",
    "runrill/py.typed",
}
DOCUMENTS = {
    "LICENSE",
    "README.md",
    "README.zh-CN.md",
    "CHANGELOG.md",
    "examples/jobs.py",
    "examples/quickstart.py",
    "docs/operations.md",
    "docs/operations.en.md",
}
LICENSE_HASH = "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30"
README_EXTERNAL_LINKS = {
    "https://github.com/cdkcyxws/runrill/wiki",
    "https://github.com/cdkcyxws/runrill/wiki/Home-zh",
    "https://pypi.org/project/runrill/",
}


def require(valid: bool, message: str) -> None:
    if not valid:
        raise ValueError(message)


def normalized(data: bytes) -> bytes:
    # Windows 工作区和 Git 源码归档可能使用不同换行，RECORD 始终核验原始字节。
    return data.replace(b"\r\n", b"\n")


class ReadmeLinks(HTMLParser):
    """提取渲染后的链接，包含引用式链接和 HTML，排除代码块中的示例。"""

    def __init__(self) -> None:
        super().__init__()
        self.urls: set[str] = set()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        for key, value in attrs:
            if key in {"href", "src"}:
                self.urls.add(value or "")


def check_readme(name: str, data: bytes) -> None:
    parser = ReadmeLinks()
    parser.feed(MarkdownIt("commonmark").render(data.decode("utf-8")))
    parser.close()

    # 使用归档文件清单进行区分大小写的检查，不依赖本机文件系统或外网。
    prefix = "https://github.com/cdkcyxws/runrill/blob/main/"
    allowed = {prefix + path for path in DOCUMENTS} | README_EXTERNAL_LINKS
    invalid = parser.urls - allowed
    require(not invalid, f"{name} 含未允许的链接或无效文件路径：{sorted(invalid)}")

    required = {"LICENSE", "examples/quickstart.py", "examples/jobs.py"}
    if name == "README.md":
        required.update({"README.zh-CN.md", "docs/operations.en.md"})
    else:
        required.update({"README.md", "docs/operations.md"})
    missing = ({prefix + path for path in required} | README_EXTERNAL_LINKS) - parser.urls
    require(not missing, f"{name} 缺少链接：{sorted(missing)}")


def read_archive(path: Path, expected: set[str]) -> dict[str, bytes]:
    dirs = {str(d) for name in expected for d in PurePosixPath(name).parents if str(d) != "."}
    seen: set[str] = set()
    files: dict[str, bytes] = {}

    def check_member(name: str, directory: bool) -> None:
        require(name in (dirs if directory else expected), "归档包含未允许的路径")
        require(name not in seen, "归档路径重复")
        seen.add(name)

    if path.suffix == ".whl":
        with zipfile.ZipFile(path) as wheel:
            for entry in wheel.infolist():
                require(entry.orig_filename == entry.filename, "wheel 路径不规范")
                mode = entry.external_attr >> 16
                if entry.is_dir():
                    require(stat.S_ISDIR(mode) and entry.file_size == 0, "wheel 目录无效")
                    check_member(entry.filename[:-1], True)
                else:
                    require(stat.S_ISREG(mode), "wheel 只允许常规文件")
                    check_member(entry.filename, False)
                    files[entry.filename] = wheel.read(entry)
    else:
        # 读到 gzip 尾部以校验 CRC。无需解包到磁盘，也不跟随链接。
        stream = io.BytesIO(gzip.decompress(path.read_bytes()))
        with tarfile.open(fileobj=stream, mode="r:") as archive:
            for member in archive:
                check_member(member.name, member.isdir())
                if member.isdir():
                    continue
                require(member.isfile(), "sdist 只允许常规文件")
                handle = archive.extractfile(member)
                if handle is None:
                    raise ValueError("sdist 文件读取失败")
                with handle:
                    files[member.name] = handle.read()
    require(files.keys() == expected, f"{path.name} 缺少 {sorted(expected - files.keys())}")
    return files


def check_record(files: dict[str, bytes], record: str) -> None:
    rows = list(csv.reader(io.StringIO(files[record].decode("utf-8"))))
    expected = [[record, "", ""]]
    for name, data in files.items():
        if name != record:
            digest = base64.urlsafe_b64encode(sha256(data).digest()).rstrip(b"=").decode("ascii")
            expected.append([name, "sha256=" + digest, str(len(data))])
    require(sorted(rows) == sorted(expected), "RECORD 文件清单、SHA256 或大小不一致")


def check_metadata(data: bytes, project: dict[str, Any]) -> None:
    headers, body = normalized(data).split(b"\n\n", 1)
    expected = [
        "Metadata-Version: 2.4",
        "Name: runrill",
        f"Version: {project['version']}",
        f"Summary: {project['description']}",
        "License-Expression: Apache-2.0",
        "License-File: LICENSE",
        "Requires-Dist: redis>=8.1,<9",
        "Requires-Python: >=3.11",
        "Project-URL: Documentation, https://github.com/cdkcyxws/runrill/wiki",
        "Project-URL: Repository, https://github.com/cdkcyxws/runrill",
        "Description-Content-Type: text/markdown",
        "Keywords: " + ",".join(project["keywords"]),
        *("Classifier: " + value for value in project["classifiers"]),
    ]
    require(Counter(headers.decode("utf-8").splitlines()) == Counter(expected), "包元数据不匹配")
    require(body == normalized((ROOT / "README.md").read_bytes()), "包描述与 README 不一致")
    check_readme("README.md", body)


def check(directory: Path) -> None:
    manifest = (ROOT / "pyproject.toml").read_bytes()
    config = tomllib.loads(manifest.decode("utf-8"))
    project = config["project"]
    version = project["version"]
    require(re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:rc[0-9]+)?", version) is not None, "版本无效")
    require(
        project["name"] == "runrill"
        and project["requires-python"] == ">=3.11"
        and project["dependencies"] == ["redis>=8.1,<9"]
        and project["license"] == "Apache-2.0"
        and project["license-files"] == ["LICENSE"],
        "项目声明与发行合同不匹配",
    )
    require(project["scripts"] == {"runrill": "runrill._cli:main"}, "入口声明无效")
    base = f"runrill-{version}"
    info = f"{base}.dist-info"
    wheel_path = directory / f"{base}-py3-none-any.whl"
    sdist_path = directory / f"{base}.tar.gz"
    wheel = read_archive(
        wheel_path,
        SOURCES
        | {
            f"{info}/{name}"
            for name in ("licenses/LICENSE", "WHEEL", "METADATA", "entry_points.txt", "RECORD")
        },
    )
    paths = DOCUMENTS | {"src/" + name for name in SOURCES}
    sdist = read_archive(
        sdist_path,
        {
            f"{base}/{name}"
            for name in paths | {"PKG-INFO", "pyproject.toml", "pyproject.toml.orig"}
        },
    )
    check_record(wheel, f"{info}/RECORD")
    require(
        re.fullmatch(
            rb"Wheel-Version: 1\.0\nGenerator: uv(?:_build)? [0-9.]+\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
            normalized(wheel[f"{info}/WHEEL"]),
        )
        is not None,
        "wheel 构建标记异常",
    )
    require(
        normalized(wheel[f"{info}/entry_points.txt"]).strip()
        == b"[console_scripts]\nrunrill = runrill._cli:main",
        "命令行入口不匹配",
    )
    require(wheel["runrill/py.typed"] == b"", "类型标记异常")
    metadata = wheel[f"{info}/METADATA"]
    check_metadata(metadata, project)
    require(normalized(sdist[f"{base}/PKG-INFO"]) == normalized(metadata), "两包元数据不一致")
    require(
        tomllib.loads(sdist[f"{base}/pyproject.toml"].decode("utf-8")) == config,
        "sdist 构建配置已改变",
    )
    require(
        normalized(sdist[f"{base}/pyproject.toml.orig"]) == normalized(manifest),
        "sdist 原始配置不匹配",
    )
    for name in paths:
        data = normalized(sdist[f"{base}/{name}"])
        data.decode("utf-8")
        require(data == normalized((ROOT / name).read_bytes()), f"源码内容不匹配 {name}")
        if name.startswith("src/"):
            require(data == normalized(wheel[name[4:]]), f"wheel 内容不匹配 {name}")
    check_readme("README.zh-CN.md", sdist[f"{base}/README.zh-CN.md"])
    print("中英文 README 链接检查通过，wheel 和 sdist 项目描述一致")
    license_data = normalized(wheel[f"{info}/licenses/LICENSE"])
    require(
        license_data == normalized(sdist[f"{base}/LICENSE"])
        and sha256(license_data).hexdigest() == LICENSE_HASH,
        "Apache-2.0 许可文本不匹配",
    )
    for path, files in ((wheel_path, wheel), (sdist_path, sdist)):
        print(f"{path.name}  {len(files)} 个文件  SHA256 {sha256(path.read_bytes()).hexdigest()}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", nargs="?", type=Path, default=ROOT / "dist")
    check(parser.parse_args().directory)
