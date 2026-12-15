"""Every job of test.yml caches `.venv`; every install step of test.yml and release.yml tries again (issue #226).

The script of each install step is taken from the workflow file and run with a
stand-in `poetry` and a stand-in `sleep` first on `PATH`, under both ways
GitHub runs a bash step.
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
TEST_WORKFLOW = REPO_ROOT / ".github" / "workflows" / "test.yml"
RELEASE_WORKFLOW = REPO_ROOT / ".github" / "workflows" / "release.yml"

# A `run:` step without `shell:` on Linux, and a step with `shell: bash`.
BASH_MODES = {
    "default": ["bash", "-e"],
    "shell-bash": ["bash", "--noprofile", "--norc", "-eo", "pipefail"],
}

# `steps.<id>.outputs.<name>` in an expression of a workflow.
STEP_OUTPUT = re.compile(r"steps\.([A-Za-z0-9_-]+)\.outputs\.([A-Za-z0-9_-]+)")
# The step that names the runner image: ImageOS, or a fixed text when it is empty.
IMAGE_STEP_RUN = re.compile(r'echo "name=\$\{ImageOS:-[A-Za-z0-9_-]+\}" >> "\$GITHUB_OUTPUT"')


def _load(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _install_steps(workflow: dict) -> list[tuple[str, int, dict]]:
    return [
        (job_name, index, step)
        for job_name, job in workflow["jobs"].items()
        for index, step in enumerate(job["steps"])
        if "poetry install" in step.get("run", "")
    ]


def _all_install_steps() -> list[tuple[str, int, dict]]:
    return _install_steps(_load(TEST_WORKFLOW)) + _install_steps(_load(RELEASE_WORKFLOW))


def _step_index(steps: list[dict], predicate) -> int | None:
    for index, step in enumerate(steps):
        if predicate(step):
            return index
    return None


def _cache_index(steps: list[dict]) -> int | None:
    return _step_index(steps, lambda s: s.get("uses", "").startswith("actions/cache@"))


class TestWorkflowFiles:
    def test_every_install_step_has_the_same_retry_script(self):
        steps = _all_install_steps()
        assert len(steps) == 7  # five in test.yml, two in release.yml
        scripts = {step["run"] for _, _, step in steps}
        assert len(scripts) == 1
        script = scripts.pop()
        assert "for attempt in 1 2 3; do" in script
        assert "poetry install --no-interaction || status=$?" in script

    def test_every_install_step_runs_in_bash(self):
        # A step without `shell:` runs in bash (`bash -e`) on a Linux or macOS
        # runner and in PowerShell (`pwsh`) on Windows. These workflows use
        # Linux runners, so the test accepts a step without `shell:` only on
        # an `ubuntu-` runner.
        for path in (TEST_WORKFLOW, RELEASE_WORKFLOW):
            workflow = _load(path)
            for job_name, _, step in _install_steps(workflow):
                shell = step.get("shell")
                assert shell in (None, "bash"), (path.name, job_name)
                if shell is None:
                    runs_on = workflow["jobs"][job_name]["runs-on"]
                    assert runs_on.startswith("ubuntu-"), (path.name, job_name, runs_on)

    def test_every_test_job_configures_poetry_and_restores_the_cache_before_the_install(self):
        workflow = _load(TEST_WORKFLOW)
        for job_name, install_index, _ in _install_steps(workflow):
            steps = workflow["jobs"][job_name]["steps"]
            install_poetry = _step_index(steps, lambda s: "install poetry" in s.get("run", ""))
            configure = _step_index(steps, lambda s: "virtualenvs.in-project true" in s.get("run", ""))
            cache = _cache_index(steps)
            assert install_poetry is not None, job_name
            assert configure is not None and install_poetry < configure < install_index, job_name
            assert cache is not None and cache < install_index, job_name
            assert steps[cache]["with"]["path"] == ".venv", job_name

    def test_cache_keys_hold_image_python_version_and_lock_hash(self):
        workflow = _load(TEST_WORKFLOW)
        assert (REPO_ROOT / "poetry.lock").is_file()
        keys = {}
        for job_name, job in workflow["jobs"].items():
            steps = job["steps"]
            cache = _cache_index(steps)
            assert cache is not None, job_name
            with_ = steps[cache]["with"]
            restore_keys = with_["restore-keys"].strip().splitlines()
            assert len(restore_keys) == 1, (job_name, restore_keys)
            key, prefix = with_["key"], restore_keys[0].strip()
            assert key == prefix + "${{ hashFiles('poetry.lock') }}", job_name
            # hashFiles reads the checked-out tree.
            checkout = _step_index(steps, lambda s: s.get("uses", "").startswith("actions/checkout@"))
            assert checkout is not None and checkout < cache, job_name
            # An output of a step that is missing or comes later is an empty
            # text, and the key would lose that part without an error.
            outputs = set(STEP_OUTPUT.findall(key)) | set(STEP_OUTPUT.findall(prefix))
            assert {("image", "name"), ("setup-python", "python-version")} <= outputs, job_name
            for step_id, output in outputs:
                index = _step_index(steps, lambda s, step_id=step_id: s.get("id") == step_id)
                assert index is not None and index < cache, (job_name, step_id)
                if step_id == "setup-python":
                    assert steps[index].get("uses", "").startswith("actions/setup-python@"), job_name
                    assert output == "python-version", job_name
                elif step_id == "image":
                    assert IMAGE_STEP_RUN.fullmatch(steps[index].get("run", "").strip()), job_name
                    assert output == "name", job_name
                else:
                    pytest.fail(f"{job_name}: the cache key names an output of step {step_id!r}")
            keys[job_name] = (key, prefix)
        # test, compat, slow and gui install alike and have the same key text;
        # the Python version in it gives test (3.13) a key of its own.
        shared = {job_name: keys[job_name] for job_name in ("test", "compat", "slow", "gui")}
        assert len(set(shared.values())) == 1, shared
        # lint installs without the system packages: no other job restores
        # its environment, and it restores none of theirs.
        lint_key, lint_prefix = keys.pop("lint")
        for job_name, (key, prefix) in keys.items():
            assert not key.startswith(lint_prefix), job_name
            assert not lint_key.startswith(prefix), job_name

    @pytest.mark.skipif(shutil.which("bash") is None or os.name == "nt", reason="needs bash")
    def test_image_step_writes_image_os_or_a_fallback(self, tmp_path):
        workflow = _load(TEST_WORKFLOW)
        scripts = {
            step["run"]
            for job in workflow["jobs"].values()
            for step in job["steps"]
            if step.get("id") == "image"
        }
        assert len(scripts) == 1
        script = tmp_path / "image.sh"
        script.write_text(scripts.pop(), encoding="utf-8")
        for image_os, expected in (("ubuntu24", "name=ubuntu24"), (None, "name=unknown-image")):
            output = tmp_path / f"output-{image_os}"
            env = {key: value for key, value in os.environ.items() if key != "ImageOS"}
            env["GITHUB_OUTPUT"] = str(output)
            if image_os is not None:
                env["ImageOS"] = image_os
            subprocess.run(["bash", "-e", str(script)], env=env, check=True, timeout=30)
            assert output.read_text(encoding="utf-8").splitlines() == [expected]

    def test_release_restores_no_environment(self):
        workflow = _load(RELEASE_WORKFLOW)
        for job in workflow["jobs"].values():
            for step in job["steps"]:
                assert not step.get("uses", "").startswith("actions/cache@")
                # setup-python can restore a cache of its own too.
                if step.get("uses", "").startswith("actions/setup-python@"):
                    assert "cache" not in (step.get("with") or {})


@pytest.fixture
def stand_ins(tmp_path):
    """A `poetry` that fails a given number of times, and a `sleep` that only records."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    poetry = bin_dir / "poetry"
    poetry.write_text(
        "#!/bin/sh\n"
        'n=$(cat "$STAND_IN_DIR/count" 2>/dev/null || echo 0)\n'
        "n=$((n + 1))\n"
        'echo "$n" > "$STAND_IN_DIR/count"\n'
        'echo "$*" >> "$STAND_IN_DIR/poetry_calls"\n'
        'if [ "$n" -le "$STAND_IN_FAILS" ]; then echo "GitProtocolError" >&2; exit 1; fi\n'
        "exit 0\n",
        encoding="utf-8",
    )
    sleep = bin_dir / "sleep"
    sleep.write_text('#!/bin/sh\necho "$1" >> "$STAND_IN_DIR/sleeps"\n', encoding="utf-8")
    for program in (poetry, sleep):
        program.chmod(0o755)
    return tmp_path


def _run_install_script(tmp_path: Path, mode: str, fails: int) -> tuple[subprocess.CompletedProcess, Path]:
    script = _all_install_steps()[0][2]["run"]
    work = tmp_path / f"{mode}-{fails}"
    work.mkdir()
    script_file = work / "step.sh"
    script_file.write_text(script, encoding="utf-8")
    env = dict(os.environ)
    env["PATH"] = f"{tmp_path / 'bin'}{os.pathsep}{env.get('PATH', '')}"
    env["STAND_IN_DIR"] = str(work)
    env["STAND_IN_FAILS"] = str(fails)
    result = subprocess.run(
        [*BASH_MODES[mode], str(script_file)],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    return result, work


def _lines(path: Path) -> list[str]:
    return path.read_text(encoding="utf-8").splitlines() if path.exists() else []


@pytest.mark.skipif(shutil.which("bash") is None or os.name == "nt", reason="needs bash and POSIX stand-ins")
@pytest.mark.parametrize("mode", sorted(BASH_MODES))
class TestRetryScript:
    def test_two_failed_attempts_then_success(self, stand_ins, mode):
        result, work = _run_install_script(stand_ins, mode, fails=2)
        assert result.returncode == 0, result.stdout + result.stderr
        assert _lines(work / "poetry_calls") == ["install --no-interaction"] * 3
        assert _lines(work / "sleeps") == ["30", "60"]
        warnings = [line for line in result.stdout.splitlines() if line.startswith("::warning::")]
        assert warnings == [
            "::warning::poetry install failed (attempt 1 of 3, exit code 1); trying again in 30 s",
            "::warning::poetry install failed (attempt 2 of 3, exit code 1); trying again in 60 s",
        ]
        assert "::error::" not in result.stdout

    def test_success_at_first_attempt_has_no_pause(self, stand_ins, mode):
        result, work = _run_install_script(stand_ins, mode, fails=0)
        assert result.returncode == 0, result.stdout + result.stderr
        assert _lines(work / "poetry_calls") == ["install --no-interaction"]
        assert _lines(work / "sleeps") == []
        assert "::warning::" not in result.stdout

    def test_three_failed_attempts_fail_the_step(self, stand_ins, mode):
        result, work = _run_install_script(stand_ins, mode, fails=3)
        assert result.returncode == 1
        assert _lines(work / "poetry_calls") == ["install --no-interaction"] * 3
        assert _lines(work / "sleeps") == ["30", "60"]
        assert result.stdout.splitlines()[-1] == "::error::poetry install failed 3 times; the last exit code was 1"
