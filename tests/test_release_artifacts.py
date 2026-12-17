import zipfile
from pathlib import Path

import pytest
from release_artifacts import select_artifact, sha256


def _wheel(directory: Path, version: str, *, metadata_version: str | None = None) -> Path:
    base = f"runrill-{version}"
    path = directory / f"{base}-py3-none-any.whl"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(
            f"{base}.dist-info/METADATA", f"Name: runrill\nVersion: {metadata_version or version}\n"
        )
    return path


def test_exact_version_and_directory(tmp_path):
    _wheel(tmp_path, "0.1.0rc1")
    candidate_dir = tmp_path / "candidate"
    candidate_dir.mkdir()
    candidate = _wheel(candidate_dir, "0.1.0rc2")
    with pytest.raises(ValueError, match="0.1.0rc2.*0.1.0rc1"):
        select_artifact(tmp_path, "0.1.0rc2")
    with pytest.raises(FileNotFoundError, match="0.1.0rc2"):
        select_artifact(candidate_dir, "0.1.0rc2", sdist=True)
    artifact = select_artifact(candidate_dir, "0.1.0rc2")
    assert artifact.path == candidate
    assert artifact.digest == sha256(candidate)


@pytest.mark.parametrize(
    "extra",
    [
        "runrill-0.1.0rc1-py3-none-any.whl",
        "runrill-0.1.0rc1.tar.gz",
        "Runrill-invalid.whl",
        "runrill-0.1.0rc2.zip",
    ],
)
def test_rejects_mixed_or_invalid_artifacts(tmp_path, extra):
    _wheel(tmp_path, "0.1.0rc2")
    (tmp_path / extra).touch()
    with pytest.raises(ValueError, match="命名无效") as error:
        select_artifact(tmp_path, "0.1.0rc2")
    assert extra in str(error.value)


def test_rejects_wheel_renamed_to_expected_version(tmp_path):
    _wheel(tmp_path, "0.1.0rc2", metadata_version="0.1.0rc1")
    with pytest.raises(ValueError, match="元数据"):
        select_artifact(tmp_path, "0.1.0rc2")


def test_rejects_changed_wheel_and_missing_digest(tmp_path):
    candidate = _wheel(tmp_path, "0.1.0rc2")
    manifest = tmp_path / "SHA256SUMS"
    manifest.write_text(f"{sha256(candidate)}  {candidate.name}\n", encoding="utf-8")
    artifact = select_artifact(tmp_path, "0.1.0rc2")
    with candidate.open("ab") as out:
        out.write(b"changed")
    with pytest.raises(ValueError, match="SHA-256 不匹配"):
        artifact.verify_digest()
    with pytest.raises(ValueError, match="SHA-256 不匹配"):
        select_artifact(tmp_path, "0.1.0rc2")
    manifest.write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="缺少 SHA-256 清单条目"):
        select_artifact(tmp_path, "0.1.0rc2")
