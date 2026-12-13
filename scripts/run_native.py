"""Run the format, lint and test tools for the non-Python projects (C# and Rust).

usage: uv run python scripts/run_native.py [--format] [--check] [--test] [--exclude CSharp|rust]

Mirrors what `run_all.py` does for the Python projects:
--format  rewrites files in place (the autopep8 equivalent): `dotnet format whitespace`, `cargo fmt`.
--check   fails on warnings (the flake8/ty equivalent): `dotnet build -warnaserror`, `cargo clippy -D warnings`.
--test    runs the unit tests: `cargo test --release` (the C# project has none yet).
With no flag, all three run. Skip a project with --exclude (repeatable).
"""

import argparse
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
HOME = Path.home()


@dataclass(frozen=True)
class Step:
    project: str
    stage: str
    command: list[str]


def _tool(name: str, *fallback_dirs: Path) -> str:
    """Find an executable on PATH, or in the toolchain's default install folder."""
    found = shutil.which(name)
    if found is None:
        found = shutil.which(name, path=os.pathsep.join(str(d) for d in fallback_dirs))
    if found is None:
        raise FileNotFoundError(f"{name} not found; see README.md for installing the toolchain")
    return found


def build_steps() -> list[Step]:
    dotnet = _tool("dotnet", HOME / ".dotnet", Path(os.environ.get("ProgramFiles", "")) / "dotnet")
    cargo = _tool("cargo", HOME / ".cargo" / "bin")
    return [
        Step("CSharp", "format", [dotnet, "format", "whitespace", "CSharp.sln"]),
        Step("rust", "format", [cargo, "fmt"]),
        Step("CSharp", "check", [dotnet, "build", "CSharp.sln", "-c", "Release", "-warnaserror", "--nologo"]),
        Step("rust", "check", [cargo, "clippy", "--release", "--all-targets", "--", "-D", "warnings"]),
        Step("rust", "test", [cargo, "test", "--release"]),
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--format", action="store_true", help="Rewrite files with the formatters")
    parser.add_argument("--check", action="store_true", help="Build/lint with warnings as errors")
    parser.add_argument("--test", action="store_true", help="Run unit tests")
    parser.add_argument("--exclude", action="append", default=[], choices=["CSharp", "rust"], metavar="PROJECT")
    args = parser.parse_args(argv)
    stages = {s for s in ("format", "check", "test") if getattr(args, s)} or {"format", "check", "test"}

    env = dict(os.environ, DOTNET_CLI_TELEMETRY_OPTOUT="1", DOTNET_NOLOGO="1")
    failed: list[str] = []
    for step in build_steps():
        if step.stage not in stages or step.project in args.exclude:
            continue
        print(f"\n{'=' * 50}\nRunning {step.stage} in {step.project}: {' '.join(step.command[1:3])}\n{'=' * 50}",
              flush=True)
        result = subprocess.run(step.command, cwd=REPO_ROOT / step.project, env=env)
        if result.returncode != 0:
            failed.append(f"{step.stage} in {step.project}")
            print(f"{step.stage} failed in {step.project}!", file=sys.stderr)
    if failed:
        print(f"\nFailed: {', '.join(failed)}", file=sys.stderr)
        return 1
    print(f"\n{', '.join(sorted(stages))} passed successfully in all projects!")
    return 0


if __name__ == "__main__":
    sys.exit(main())
