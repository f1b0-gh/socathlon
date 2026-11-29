"""Build and restore the Linux x86-64 aggregate runtime without its source repositories."""
import hashlib
import json
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
from typing import Literal

from pydantic import BaseModel, ConfigDict

ROOT = Path(__file__).resolve().parents[1]
REVISION = "9208140fde87a0a517d2cab7d792a8af29bcbda2"
HARNESS = "experimental/sql-performance/run_storage_comparison.py"
LAB = ("catalogue common harness iceberg iceberg_access iceberg_combined iceberg_layout "
       "iceberg_runner iceberg_tuning run_iceberg_runner run_storage_comparison source_evidence "
       "storage_comparison").split()
PERF = "cases conversion execution services storage".split()
FILES = (
    [f"experimental/sql-performance/{name}.py" for name in LAB]
    + [f"tests/performance/{name}.py" for name in PERF]
    + ["tests/performance/detection-count.yml", "tests/performance/requirements.txt",
       "rsigma-antalya-runner/scripts/iceberg_fixture.py", "rust-toolchain.toml", "upstream.lock.json",
       "LICENSE", "THIRD_PARTY_NOTICES.md", "local/upstream/rsigma/LICENSE"]
)


class Receipt(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    revision: str
    binary_sha256: str
    rustc: str
    python: str
    packages: list[str]


class Bundle(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")
    format: Literal[1]
    target: Literal["cpython-3.13.13-linux-x86_64"]
    prepared: Receipt
    files: dict[str, str]


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def inventory(directory, *, skip=None):
    files = {}
    for path in sorted(directory.rglob("*")):
        if path == skip:
            continue
        if path.is_symlink() or not (path.is_file() or path.is_dir()):
            raise ValueError(f"Unsupported bundle entry: {path}")
        if path.is_file():
            files[path.relative_to(directory).as_posix()] = digest(path)
    return files


def require_target():
    if (platform.system(), platform.machine(), platform.python_version()) != ("Linux", "x86_64", "3.13.13"):
        raise ValueError("Use uv run with the project's CPython 3.13.13 on Linux x86-64")


def setup_runtime(work, wheels=None):
    subprocess.run(["uv", "venv", "--offline", "--python", sys.executable, work / "venv"], check=True)
    runtime = work / "venv/bin/python"
    source = (["--offline", "--no-index", "--find-links", wheels] if wheels is not None else
              ["--default-index", "https://pypi.org/simple"])
    subprocess.run(["uv", "pip", "sync", "--python", runtime, "--require-hashes", "--only-binary",
                    ":all:", *source, work / "rsigma/tests/performance/requirements.txt",
                    ROOT / "scripts/arrow-requirements.txt"], check=True)
    subprocess.run(["uv", "pip", "check", "--python", runtime], check=True)
    return runtime


def pack(work, dest, receipt):
    require_target()
    dest.mkdir(exist_ok=False, parents=True)
    for name in FILES:
        target = dest / "rsigma" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(work / "rsigma" / name, target)
    shutil.copy2(work / "rsigma-performance", dest)
    wheels = dest / "wheels"
    wheels.mkdir()
    # ensurepip is supplied with the pinned interpreter. pip's download command
    # materializes wheels for a fresh offline uv installation on the runner.
    with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
        subprocess.run([sys.executable, "-m", "venv", tmp], check=True)
        subprocess.run([Path(tmp) / "bin/pip", "download", "--index-url", "https://pypi.org/simple",
                        "--dest", wheels, "--only-binary=:all:", "--no-deps", "--require-hashes",
                        "-r", dest / "rsigma/tests/performance/requirements.txt",
                        "-r", ROOT / "scripts/arrow-requirements.txt"], check=True)
    data = Bundle(format=1, target="cpython-3.13.13-linux-x86_64",
                  prepared=receipt, files=inventory(dest))
    (dest / "bundle.json").write_text(data.model_dump_json(indent=2) + "\n")


def install(src, work):
    require_target()
    manifest = src / "bundle.json"
    if manifest.is_symlink():
        raise ValueError("Bundle manifest must be a regular file")
    info = Bundle.model_validate_json(manifest.read_bytes())
    if info.prepared.revision != REVISION or inventory(src, skip=manifest) != info.files:
        raise ValueError("Bundle revision, inventory or checksum differs")
    wheels = {name for name in info.files if name.startswith("wheels/")}
    payload = {f"rsigma/{name}" for name in FILES} | {"rsigma-performance"}
    if (not wheels or any(Path(name).parent.as_posix() != "wheels" or not name.endswith(".whl")
                          for name in wheels) or set(info.files) != payload | wheels):
        raise ValueError("Unexpected engine harness inventory")
    work.mkdir(exist_ok=False, parents=True)
    shutil.copytree(src / "rsigma", work / "rsigma")
    shutil.copy2(src / "rsigma-performance", work)
    if digest(work / "rsigma-performance") != info.prepared.binary_sha256:
        raise ValueError("Bundled converter differs from the preparation receipt")
    runtime = setup_runtime(work, src / "wheels")
    subprocess.run([runtime, "-B", work / "rsigma" / HARNESS, "--help"], check=True)
    libraries = subprocess.check_output(["ldd", work / "rsigma-performance"], text=True)
    if "not found" in libraries:
        raise ValueError("The bundled converter needs unavailable shared libraries")
    (work / "runtime-files.json").write_text(json.dumps(inventory(work / "rsigma")))
    (work / "prepared.json").write_text(info.prepared.model_dump_json(indent=2) + "\n")
