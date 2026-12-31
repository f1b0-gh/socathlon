#!/usr/bin/env python3
"""Prepare, inspect or launch the pinned RSigma aggregate comparison."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile

import bundle
from bundle import HARNESS, REVISION, ROOT, digest
from controls import verify
from models import EngineReport

REPOSITORY = "https://github.com/f1b0-gh/rsigma-antalya.git"
PUBLIC_ROUTES = {"hot", "pin", "catalogue", "pysigma_ch", "pysigma_esql", "pysigma_lucene"}
PROFILES = {
    "smoke": dict(rows=8192, sessions=1, warmups=1, samples=1),
    "campaign": dict(rows=1_000_000, sessions=2, warmups=2, samples=7),
}


def output(*args, cwd=None):
    return subprocess.check_output(args, cwd=cwd, text=True).strip()


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def plan(profile):
    return dict(workload="rsigma-aggregate", profile=profile, layout="time256k",
                revision=REVISION, **PROFILES[profile])


def launch_args(work, evidence, profile):
    args = [work / "venv/bin/python", "-B", "-u", work / "rsigma" / HARNESS,
            "--binary", work / "rsigma-performance", "--layout", "time256k",
            "--output", evidence / "engine"]
    for name, value in PROFILES[profile].items():
        args.extend(["--" + name, str(value)])
    return args


def prepare(work, source=None, sigma_source=None):
    verify()
    bundle.require_target()
    work.mkdir(parents=True, exist_ok=False)
    repo = work / "rsigma"
    subprocess.run(["git", "init", "--quiet", repo], check=True)
    subprocess.run(["git", "fetch", "--depth=1", "--no-tags", source or REPOSITORY, REVISION], cwd=repo, check=True)
    subprocess.run(["git", "checkout", "--quiet", "--detach", REVISION], cwd=repo, check=True)
    upstream_args = ["--source", sigma_source] if sigma_source else []
    subprocess.run([sys.executable, "scripts/upstream.py", "prepare", *upstream_args], cwd=repo, check=True)
    runtime = bundle.setup_runtime(work)
    # The target is disposable. Only the qualified release binary is needed for timing.
    with tempfile.TemporaryDirectory(prefix="build-", dir=work) as target:
        subprocess.run(["cargo", "build", "--locked", "--release", "--manifest-path",
                        "tests/performance/Cargo.toml", "--target-dir", target], cwd=repo, check=True)
        shutil.copy2(Path(target) / "release/rsigma-performance", work / "rsigma-performance")
    subprocess.run([runtime, "-B", repo / HARNESS, "--help"], check=True)
    subprocess.run([runtime, "-c", "import pyarrow as pa; pa.Table.from_pylist([{'id': 1}])"], check=True)
    save(work / "prepared.json", {
        "revision": output("git", "rev-parse", "HEAD", cwd=repo),
        "binary_sha256": digest(work / "rsigma-performance"),
        "rustc": output("rustc", "-Vv", cwd=repo),
        "python": output(runtime, "-V"), "packages": output("uv", "pip", "freeze", "--exclude", "pip", "--python", runtime).splitlines(),
    })


def check_prepared(work: Path) -> bundle.Receipt:
    proof = bundle.Receipt.model_validate_json((work / "prepared.json").read_bytes())
    repo = work / "rsigma"
    if proof.revision != REVISION:
        raise ValueError("Prepared RSigma revision differs from the pin")
    files = work / "runtime-files.json"
    if files.exists():
        if bundle.inventory(repo) != json.loads(files.read_text()):
            raise ValueError("Installed harness differs from the bundle")
    elif (output("git", "rev-parse", "HEAD", cwd=repo) != REVISION
          or output("git", "status", "--porcelain", "--untracked-files=all", cwd=repo)):
        raise ValueError("Prepared harness checkout has changes")
    if digest(work / "rsigma-performance") != proof.binary_sha256:
        raise ValueError("Prepared converter digest differs")
    runtime = work / "venv/bin/python"
    if output(runtime, "-V") != proof.python or output("uv", "pip", "freeze", "--exclude", "pip", "--python", runtime).splitlines() != proof.packages:
        raise ValueError("Prepared Python environment differs")
    return proof


def check_host(work):
    if (platform.system(), platform.machine()) != ("Linux", "x86_64"):
        raise ValueError("The engine harness uses Linux x86-64 and a local Docker bridge")
    info = json.loads(output("docker", "info", "--format", "{{json .}}"))
    endpoint = os.environ.get("DOCKER_HOST") or output(
        "docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    if not endpoint.startswith("unix://") or info["OSType"] != "linux":
        raise ValueError("Use a local Linux Docker daemon")
    if int(info["NCPU"]) < 4 or int(info["MemTotal"]) < 12 * 1024**3:
        raise ValueError("The aggregate comparison needs at least 4 host CPUs and 12 GiB RAM")
    disk_free = shutil.disk_usage(work).free
    if disk_free < 6 * 1024**3:
        raise ValueError("Reserve at least 6 GiB of free working disk after preparation")
    return {"docker_version": info["ServerVersion"], "docker_root": info["DockerRootDir"],
            "cpu_count": info["NCPU"], "memory_bytes": info["MemTotal"], "free_work_bytes": disk_free,
            "kernel": platform.release(), "arch": platform.machine(), "cpu": output("lscpu"),
            "github": {k: os.environ[k] for k in ("GITHUB_RUN_ID", "GITHUB_RUN_ATTEMPT", "ImageVersion",
                                                  "ImageOS", "RUNNER_ENVIRONMENT") if k in os.environ}}


def validate_report(report: EngineReport, profile: str) -> None:
    cfg = PROFILES[profile]
    if (report.complete is not True or report.rows != cfg["rows"]
            or report.layout.name != "time256k" or len(report.sessions) != cfg["sessions"]):
        raise ValueError("Engine report differs from the requested cohort")
    for session in report.sessions:
        if session.complete is not True or set(session.profiles) != {
            "contains", "count", "distinct_exact", "distinct_hll"
        }:
            raise ValueError("Incomplete workload coverage")
        for name, result in session.profiles.items():
            routes = set(result.queries)
            required = {"hot", "pin", "catalogue"}
            if name != "distinct_exact":
                required.add("pysigma_esql")
            if name == "contains":
                required.add("pysigma_lucene")
            if not required <= routes:
                raise ValueError(f"{name}: missing a required comparison route")
            observed = Counter((sample.route, sample.iteration, sample.warmup)
                               for sample in result.executions)
            expected = Counter((route, iteration, iteration < cfg["warmups"]) for route in routes
                               for iteration in range(cfg["warmups"] + cfg["samples"]))
            if observed != expected:
                raise ValueError(f"{name}: missing, duplicate or mislabelled samples")


def public_medians(report: EngineReport) -> list[dict[str, dict[str, float]]]:
    return [
        {name: {route: statistics.median(s.wall_ns for s in result.executions
                                         if s.route == route and not s.warmup) / 1e6
                for route in sorted(PUBLIC_ROUTES.intersection(result.queries))}
         for name, result in session.profiles.items()} for session in report.sessions
    ]


def public_samples(report: EngineReport) -> list[dict[str, list[dict]]]:
    """Keep trial order and numeric timings without exposing engine diagnostics."""
    return [
        {name: [s.model_dump(include={"route", "iteration", "warmup", "wall_ns"})
                for s in result.executions if s.route in PUBLIC_ROUTES]
         for name, result in session.profiles.items()}
        for session in report.sessions
    ]


def run(work, evidence, profile):
    verify()
    proof = check_prepared(work)
    evidence.mkdir(parents=True, exist_ok=False)
    manifest = {"plan": plan(profile), "prepared": proof.model_dump(), "state": "incomplete",
                "started_utc": datetime.now(timezone.utc).isoformat(),
                "socathlon_revision": output("git", "rev-parse", "HEAD", cwd=ROOT)}
    summary = {"plan": plan(profile), "state": "incomplete"}
    try:
        if output("git", "status", "--porcelain", "--untracked-files=all", cwd=ROOT):
            raise ValueError("Commit the SOCathlon worktree before timing to identify the harness")
        manifest["host"] = check_host(evidence)
        save(evidence / "manifest.json", manifest)
        with (evidence / "runner.log").open("w") as log:
            subprocess.run(launch_args(work, evidence, profile), cwd=work / "rsigma",
                           stdout=log, stderr=subprocess.STDOUT, check=True)
        report = EngineReport.model_validate_json((evidence / "engine/report.json").read_bytes())
        validate_report(report, profile)
        summary["session_medians_ms"] = public_medians(report)
        summary["session_samples"] = public_samples(report)
        summary["state"] = manifest["state"] = "complete"
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as err:
        manifest["error"] = str(err)
        raise
    finally:
        save(evidence / "summary.json", summary)
        manifest["finished_utc"] = datetime.now(timezone.utc).isoformat()
        save(evidence / "manifest.json", manifest)
        save(evidence / "sha256.json", {str(p.relative_to(evidence)): digest(p)
                                       for p in sorted(evidence.rglob("*")) if p.is_file()})


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="command", required=True)
    dry = commands.add_parser("plan", help="validate reference cases and print the schedule offline")
    dry.add_argument("--profile", choices=PROFILES, default="smoke")
    setup = commands.add_parser("prepare", help="install dependencies and build the converter without engines")
    setup.add_argument("--source", type=Path, help="local RSigma integration checkout containing the pin")
    setup.add_argument("--sigma-source", type=Path, help="local Sigma upstream checkout containing its pin")
    setup.add_argument("--work-dir", type=Path, required=True)
    package = commands.add_parser("pack", help="export a prepared runtime with its wheelhouse")
    package.add_argument("--work-dir", type=Path, required=True)
    package.add_argument("--output", type=Path, required=True)
    restore = commands.add_parser("install", help="restore a package offline without source checkouts")
    restore.add_argument("--bundle", type=Path, required=True)
    restore.add_argument("--work-dir", type=Path, required=True)
    timed = commands.add_parser("run", help="start engines and measure the selected profile")
    timed.add_argument("--profile", choices=PROFILES, required=True)
    timed.add_argument("--work-dir", type=Path, required=True)
    timed.add_argument("--output", type=Path, required=True)
    args = cli.parse_args()
    if args.command == "plan":
        verify()
        print(json.dumps(plan(args.profile), indent=2))
    elif args.command == "prepare":
        prepare(args.work_dir.resolve(), args.source.resolve() if args.source else None,
                args.sigma_source.resolve() if args.sigma_source else None)
    elif args.command == "pack":
        work = args.work_dir.resolve()
        bundle.pack(work, args.output.resolve(), check_prepared(work))
    elif args.command == "install":
        work = args.work_dir.resolve()
        bundle.install(args.bundle.resolve(), work)
        check_prepared(work)
    else:
        run(args.work_dir.resolve(), args.output.resolve(), args.profile)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
        sys.exit(f"socathlon: {error}")
