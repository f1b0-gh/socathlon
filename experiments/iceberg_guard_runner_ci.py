"""Run the normal proof-backed runner test using its public, LO-disabled dependency graph."""

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tomllib


def toml_value(value):
    if isinstance(value, dict):
        return (
            "{ "
            + ", ".join(f"{key} = {toml_value(v)}" for key, v in value.items())
            + " }"
        )
    return json.dumps(value)


def prepare(repo, work):
    runner = repo / "rsigma-antalya-runner"
    client = work / "client" / "antalya-rs"
    subprocess.run(
        [
            sys.executable,
            runner / "scripts/source_bundle.py",
            "restore",
            "--release",
            runner / "dependencies",
            "--destination",
            client.parent,
        ],
        check=True,
    )
    source = tomllib.loads((runner / "Cargo.toml").read_text())
    manifest = work / "runner"
    manifest.mkdir()
    for folder in ("src", "tests"):
        (manifest / folder).symlink_to(runner / folder, target_is_directory=True)
    # Cargo resolves optional private Git dependencies even with LO disabled.
    # Keep every non-LO normal dependency and use the exact Rust sources and test.
    deps = {k: v for k, v in source["dependencies"].items() if not k.startswith("lo-")}
    for dep in deps.values():
        if isinstance(dep, dict) and "path" in dep:
            dep["path"] = str((runner / dep["path"]).resolve())
    deps["antalya-rs"]["path"] = str(client)
    package = {
        k: source["package"][k] for k in ("name", "version", "edition", "rust-version")
    }
    sections = {
        "package": package,
        "workspace": {},
        "dependencies": deps,
        "dev-dependencies": {"tokio": source["dev-dependencies"]["tokio"]},
        "features": {
            "default": [],
            "lo": [],
            "lo-test": [],
            "tls": [],
            "emergency-hot": [],
            "iceberg-wildcard": source["features"]["iceberg-wildcard"],
        },
        "profile.test": source["profile"]["test"],
    }
    text = ""
    for name, entries in sections.items():
        text += f"[{name}]\n"
        text += "".join(f"{key} = {toml_value(val)}\n" for key, val in entries.items())
    (manifest / "Cargo.toml").write_text(text)
    shutil.copyfile(runner / "Cargo.lock", manifest / "Cargo.lock")
    cargo = [
        "cargo",
        "tree",
        "--manifest-path",
        manifest / "Cargo.toml",
        "--features",
        "iceberg-wildcard",
    ]
    subprocess.run(cargo, check=True, stdout=subprocess.DEVNULL, cwd=repo)

    def packages(lock):
        return {
            (p["name"], p["version"], p.get("source"), p.get("checksum"))
            for p in tomllib.loads(lock.read_text())["package"]
        }

    if unexpected := packages(manifest / "Cargo.lock") - packages(
        runner / "Cargo.lock"
    ):
        raise ValueError(
            f"Public build differs from pinned runner dependency versions: {unexpected}"
        )
    return manifest, client


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo", required=True, type=Path)
    parser.add_argument("--work", required=True, type=Path)
    parser.add_argument("--prepare-only", action="store_true")
    args = parser.parse_args()
    repo, work = args.repo.resolve(), args.work.resolve()
    work.mkdir(parents=True, exist_ok=False)
    manifest, client = prepare(repo, work)
    if args.prepare_only:
        return
    env = dict(
        os.environ,
        CARGO_TARGET_DIR=str(work / "target"),
        RSIGMA_ICEBERG_WILDCARD="1",
        RSIGMA_CORRELATION_BENCH_ROWS="1024",
    )
    cargo = [
        "cargo",
        "test",
        "--locked",
        "--manifest-path",
        manifest / "Cargo.toml",
        "--no-default-features",
        "--features",
        "iceberg-wildcard",
        "--test",
        "correlation_batch_live",
    ]
    runner = repo / "rsigma-antalya-runner"
    subprocess.run([*cargo, "--no-run"], env=env, cwd=runner, check=True)
    case = "identity::wildcard::guarded_detection_preserves_occurrences"
    tests = subprocess.check_output(
        [*cargo, "--", "--list", "--ignored"], env=env, cwd=runner, text=True
    )
    if f"{case}: test" not in tests.splitlines():
        raise ValueError("The requested runner qualification was not compiled")
    py = sys.executable
    subprocess.run(
        [
            py,
            client / "scripts/fixture.py",
            py,
            repo / "experimental/sql-performance/runner_fixture_4g.py",
            py,
            runner / "scripts/iceberg_fixture.py",
            py,
            runner / "tests/correlation_batch_live/identity_fixture.py",
            *cargo,
            "--",
            "--exact",
            case,
            "--ignored",
            "--nocapture",
        ],
        env=env,
        cwd=runner,
        check=True,
    )


if __name__ == "__main__":
    main()
