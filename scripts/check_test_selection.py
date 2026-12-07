#!/usr/bin/env python3
"""Fail when a test is selected by no job of the CI test workflow (issue #150).

Each pytest command of `.github/workflows/test.yml` is run with
`--collect-only`, so no test is executed: the check compares the tests each
command selects with all tests of the repository. A test that no command
selects must carry a marker of the "Run by hand" list in `tests/README.md`.
A collection error fails the check too, because a test file that cannot be
collected runs in no job.

Usage (from the repository root):

    poetry run python scripts/check_test_selection.py

The module is also the pytest plugin that writes the collected tests: the
check starts pytest with `-p check_test_selection` and this folder on the
module search path.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
from dataclasses import dataclass, field
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_WORKFLOW = Path(".github/workflows/test.yml")
DEFAULT_README = Path("tests/README.md")

_PLUGIN = Path(__file__).stem
_OUT_ENV = "CHECK_TEST_SELECTION_OUT"
_MANUAL_HEADING = re.compile(r"^(#+)\s+Run by hand\s*$")
_MANUAL_ITEM = re.compile(r"^- `([A-Za-z_]\w*)`: \S")
_MAX_LISTED = 200


class CheckError(Exception):
    """The check cannot be done (unreadable workflow or README, collection error)."""


@dataclass
class PytestCommand:
    """One pytest command of a workflow step."""

    job: str
    step: str
    args: tuple[str, ...]
    env: dict[str, str] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# pytest plugin: runs inside the collecting pytest process
# ---------------------------------------------------------------------------


def pytest_collection_finish(session) -> None:  # pragma: no cover - runs in the child process
    out = os.environ.get(_OUT_ENV)
    if not out:
        return
    tests = {item.nodeid: sorted({mark.name for mark in item.iter_markers()}) for item in session.items}
    Path(out).write_text(json.dumps(tests), encoding="utf-8")


# ---------------------------------------------------------------------------
# Workflow and README
# ---------------------------------------------------------------------------


def _plain_env(*mappings: dict | None) -> dict[str, str]:
    env: dict[str, str] = {}
    for mapping in mappings:
        for key, value in (mapping or {}).items():
            text = str(value)
            if "${{" not in text:
                env[str(key)] = text
    return env


def workflow_pytest_commands(workflow: dict) -> list[PytestCommand]:
    """Return every pytest command of the workflow's `run` steps.

    A line continued with a backslash is one command. A command that holds a
    GitHub expression (`${{ ... }}`) is refused: its selection is only known
    on the runner.
    """
    commands: list[PytestCommand] = []
    jobs = workflow.get("jobs") or {}
    for job_name, job in jobs.items():
        for step in job.get("steps") or []:
            run = step.get("run")
            if not run:
                continue
            env = _plain_env(workflow.get("env"), job.get("env"), step.get("env"))
            for line in str(run).replace("\\\n", " ").splitlines():
                try:
                    tokens = shlex.split(line, comments=True)
                except ValueError as exc:
                    raise CheckError(f"job {job_name}: cannot read the line {line.strip()!r}: {exc}") from exc
                if "pytest" not in tokens:
                    continue
                if "${{" in line:
                    raise CheckError(
                        f"job {job_name}: the pytest command holds a GitHub expression, so the tests it "
                        f"selects cannot be checked: {line.strip()}"
                    )
                args = tuple(tokens[tokens.index("pytest") + 1 :])
                commands.append(PytestCommand(str(job_name), str(step.get("name", "")), args, env))
    return commands


def manual_markers(readme_text: str) -> dict[str, str]:
    """Return the markers of the "Run by hand" section of the tests README.

    Each item of the section has the form ``- `marker`: reason``.
    """
    lines = readme_text.splitlines()
    for index, line in enumerate(lines):
        heading = _MANUAL_HEADING.match(line)
        if heading:
            level = len(heading.group(1))
            break
    else:
        raise CheckError('the tests README has no section "Run by hand"')

    markers: dict[str, str] = {}
    for line in lines[index + 1 :]:
        next_heading = re.match(r"^(#+)\s", line)
        if next_heading and len(next_heading.group(1)) <= level:
            break
        item = _MANUAL_ITEM.match(line)
        if item:
            markers[item.group(1)] = line.split(":", 1)[1].strip()
    return markers


def unselected(all_tests: dict[str, list[str]], selected: set[str], manual: set[str]) -> list[str]:
    """Return the tests that no command selects and that carry no marker run by hand."""
    return sorted(
        test_id
        for test_id, markers in all_tests.items()
        if test_id not in selected and not manual.intersection(markers)
    )


# ---------------------------------------------------------------------------
# Collection
# ---------------------------------------------------------------------------


def collect(args: tuple[str, ...] | list[str], env: dict[str, str], root: Path) -> dict[str, list[str]]:
    """Return the tests (node id -> marker names) that `pytest <args>` selects in `root`."""
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "tests.json"
        child_env = {**os.environ, **env, _OUT_ENV: str(out)}
        child_env["PYTHONPATH"] = os.pathsep.join(
            part for part in (str(Path(__file__).resolve().parent), os.environ.get("PYTHONPATH", "")) if part
        )
        command = [
            sys.executable, "-m", "pytest", *args,
            "--collect-only", "-q", "-p", _PLUGIN, "-p", "no:cacheprovider",
        ]
        proc = subprocess.run(command, cwd=root, env=child_env, capture_output=True, text=True)
        # 5: no test selected, which is a valid (empty) selection.
        if proc.returncode not in (0, 5):
            output = (proc.stdout + proc.stderr).strip().splitlines()
            tail = "\n".join(output[-40:])
            raise CheckError(f"pytest {shlex.join(args)} failed to collect (exit {proc.returncode}):\n{tail}")
        if not out.exists():
            return {}
        return json.loads(out.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", type=Path, default=REPO_ROOT, help="repository root (default: this repository)")
    parser.add_argument("--workflow", type=Path, default=DEFAULT_WORKFLOW, help="workflow file, below the root")
    parser.add_argument("--readme", type=Path, default=DEFAULT_README, help="tests README, below the root")
    options = parser.parse_args(argv)
    root = options.root.resolve()

    import yaml

    try:
        try:
            workflow = yaml.safe_load((root / options.workflow).read_text(encoding="utf-8")) or {}
        except yaml.YAMLError as exc:
            raise CheckError(f"{options.workflow} is no valid YAML: {exc}") from exc
        commands = workflow_pytest_commands(workflow)
        if not commands:
            raise CheckError(f"{options.workflow} has no pytest command")
        manual = manual_markers((root / options.readme).read_text(encoding="utf-8"))

        all_tests = collect(["--override-ini", "addopts="], {}, root)
        selected: set[str] = set()
        for command in commands:
            tests = collect(command.args, command.env, root)
            print(f"{command.job}: {len(tests)} tests ({shlex.join(command.args)})")
            selected.update(tests)
    except (CheckError, OSError) as exc:
        print(f"check_test_selection: {exc}", file=sys.stderr)
        return 1

    missing = unselected(all_tests, selected, set(manual))
    if missing:
        print(
            f"\n{len(missing)} of {len(all_tests)} tests are selected by no job of {options.workflow} "
            f'and carry no marker of the "Run by hand" list of {options.readme}:',
            file=sys.stderr,
        )
        for test_id in missing[:_MAX_LISTED]:
            print(f"  {test_id}", file=sys.stderr)
        if len(missing) > _MAX_LISTED:
            print(f"  ... and {len(missing) - _MAX_LISTED} more", file=sys.stderr)
        print(
            "\nSelect them in a job, or add their marker to the \"Run by hand\" list with the reason.",
            file=sys.stderr,
        )
        return 1

    by_hand = sum(1 for test_id in all_tests if test_id not in selected)
    print(f"\nAll {len(all_tests)} tests are selected by a job ({by_hand} run by hand: {', '.join(sorted(manual))}).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
