"""Run the dbt project in `dbt/` from Python (CLI and Airflow).

dbt lives in its own virtualenv in the Airflow container, so the executable is
configurable. When OPENLINEAGE_URL is set, `dbt-ol` (from openlineage-dbt) wraps
the same command and emits lineage for every model and test.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import os
from pathlib import Path
import shutil
import subprocess
import sys

DEFAULT_PROJECT_DIR = Path("dbt")


@dataclass(frozen=True)
class DbtResult:
    command: list[str]
    returncode: int
    output: str

    @property
    def ok(self) -> bool:
        return self.returncode == 0


def build_dbt_command(
    args: Sequence[str],
    project_dir: Path = DEFAULT_PROJECT_DIR,
    env: Mapping[str, str] | None = None,
) -> list[str]:
    environment = env if env is not None else os.environ
    lineage_enabled = bool(environment.get("OPENLINEAGE_URL", "").strip())
    if lineage_enabled:
        executable = environment.get("DBT_OL_EXECUTABLE", "").strip() or _sibling(environment, "dbt-ol")
    else:
        executable = environment.get("DBT_EXECUTABLE", "").strip() or _default_executable("dbt", environment)
    return [executable, *args, "--project-dir", str(project_dir), "--profiles-dir", str(project_dir)]


def run_dbt(
    args: Sequence[str],
    project_dir: Path = DEFAULT_PROJECT_DIR,
    env: Mapping[str, str] | None = None,
    timeout_seconds: int = 1800,
) -> DbtResult:
    environment = dict(env if env is not None else os.environ)
    command = build_dbt_command(args, project_dir, environment)
    if shutil.which(command[0], path=environment.get("PATH")) is None and not Path(command[0]).exists():
        raise RuntimeError(f"dbt executable not found: {command[0]} (install requirements-dbt.txt or set DBT_EXECUTABLE)")
    completed = subprocess.run(
        command,
        env=environment,
        text=True,
        capture_output=True,
        timeout=timeout_seconds,
    )
    output = "\n".join(part for part in (completed.stdout.strip(), completed.stderr.strip()) if part)
    return DbtResult(command=command, returncode=completed.returncode, output=output)


def _sibling(environment: Mapping[str, str], name: str) -> str:
    """dbt-ol installed next to the configured dbt executable, else on PATH."""
    dbt_executable = environment.get("DBT_EXECUTABLE", "").strip()
    if dbt_executable and "/" in dbt_executable:
        return str(Path(dbt_executable).with_name(name))
    return _default_executable(name, environment)


def _default_executable(name: str, environment: Mapping[str, str]) -> str:
    """`name` on PATH, else the one installed next to the running interpreter (an unactivated venv)."""
    if shutil.which(name, path=environment.get("PATH")):
        return name
    candidate = Path(sys.executable).with_name(name)
    return str(candidate) if candidate.exists() else name
