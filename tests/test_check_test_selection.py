"""Tests of scripts/check_test_selection.py: every test is selected by a CI job (issue #150)."""

from __future__ import annotations

import importlib.util
import sys
import textwrap
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / "scripts" / "check_test_selection.py"


@pytest.fixture(scope="module")
def check():
    spec = importlib.util.spec_from_file_location("check_test_selection_under_test", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses look the module up by name
    try:
        spec.loader.exec_module(module)
        yield module
    finally:
        sys.modules.pop(spec.name, None)


def _workflow(run: str, env: dict | None = None) -> dict:
    step = {"name": "Run", "run": run}
    if env:
        step["env"] = env
    return {"jobs": {"job": {"steps": [{"uses": "actions/checkout@v4"}, step]}}}


class TestWorkflowPytestCommands:
    def test_reads_the_command_and_the_env_of_the_step(self, check):
        commands = check.workflow_pytest_commands(
            _workflow('poetry run pytest -m "slow and not gui_offscreen" -q', {"QT_QPA_PLATFORM": "offscreen"})
        )
        assert len(commands) == 1
        assert commands[0].job == "job"
        assert commands[0].args == ("-m", "slow and not gui_offscreen", "-q")
        assert commands[0].env == {"QT_QPA_PLATFORM": "offscreen"}

    def test_a_continued_line_is_one_command(self, check):
        run = "poetry run pytest \\\n  tests/a.py \\\n  tests/b.py \\\n  --override-ini addopts= -q\n"
        (command,) = check.workflow_pytest_commands(_workflow(run))
        assert command.args == ("tests/a.py", "tests/b.py", "--override-ini", "addopts=", "-q")

    def test_lines_without_pytest_are_left_out(self, check):
        run = "poetry install --no-interaction\npoetry run python -m pytest tests -q\necho done\n"
        (command,) = check.workflow_pytest_commands(_workflow(run))
        assert command.args == ("tests", "-q")

    def test_a_github_expression_in_the_command_is_refused(self, check):
        with pytest.raises(check.CheckError, match="GitHub expression"):
            check.workflow_pytest_commands(_workflow("poetry run pytest ${{ matrix.test_file }} -q"))

    def test_a_github_expression_in_the_env_is_left_out(self, check):
        (command,) = check.workflow_pytest_commands(
            _workflow("pytest -q", {"A": "${{ secrets.X }}", "B": "1"})
        )
        assert command.env == {"B": "1"}

    def test_the_repository_workflow_selects_by_marker(self, check):
        workflow = yaml.safe_load((REPO_ROOT / ".github/workflows/test.yml").read_text(encoding="utf-8"))
        commands = check.workflow_pytest_commands(workflow)
        assert commands
        for command in commands:
            assert "-m" in command.args, f"job {command.job} does not select by marker: {command.args}"


class TestManualMarkers:
    def test_reads_the_items_of_the_section(self, check):
        readme = textwrap.dedent(
            """\
            # Tests

            ## Run by hand

            The check reads this list.

            - `gui_live`: needs a live display.
            - `e01`: needs an E01 image.
            - not an item

            ## Next

            - `other`: not in the section
            """
        )
        assert check.manual_markers(readme) == {"gui_live": "needs a live display.", "e01": "needs an E01 image."}

    def test_a_deeper_heading_stays_in_the_section(self, check):
        readme = "### Run by hand\n\n- `a`: one\n\n#### Detail\n\n- `b`: two\n\n## Next\n\n- `c`: three\n"
        assert set(check.manual_markers(readme)) == {"a", "b"}

    def test_a_readme_without_the_section_is_refused(self, check):
        with pytest.raises(check.CheckError, match="Run by hand"):
            check.manual_markers("# Tests\n\n- `e01`: reason\n")

    def test_the_repository_readme_has_the_list(self, check):
        markers = check.manual_markers((REPO_ROOT / "tests/README.md").read_text(encoding="utf-8"))
        assert {"gui_live", "e01"} <= set(markers)


class TestUnselected:
    def test_a_test_in_no_selection_and_without_a_manual_marker_is_reported(self, check):
        all_tests = {"t::a": [], "t::b": ["newmarker"], "t::c": ["gui_live"], "t::d": ["slow"]}
        selected = {"t::a", "t::d"}
        assert check.unselected(all_tests, selected, {"gui_live"}) == ["t::b"]

    def test_everything_selected_reports_nothing(self, check):
        assert check.unselected({"t::a": ["x"]}, {"t::a"}, set()) == []


# ---------------------------------------------------------------------------
# End to end: the check on a small project, with real pytest collection
# ---------------------------------------------------------------------------


def _project(root: Path, *, readme_markers: str) -> Path:
    (root / "pytest.ini").write_text(
        textwrap.dedent(
            """\
            [pytest]
            testpaths = tests
            markers =
                newmarker: a marker that no job selects
                handrun: a marker on the hand list
            addopts = -m "not newmarker and not handrun"
            """
        ),
        encoding="utf-8",
    )
    tests = root / "tests"
    tests.mkdir()
    (tests / "test_sample.py").write_text(
        textwrap.dedent(
            """\
            import pytest

            def test_plain():
                pass

            @pytest.mark.newmarker
            def test_new():
                pass

            @pytest.mark.handrun
            def test_by_hand():
                pass
            """
        ),
        encoding="utf-8",
    )
    (tests / "README.md").write_text(f"# Tests\n\n## Run by hand\n\n{readme_markers}\n", encoding="utf-8")
    workflows = root / ".github" / "workflows"
    workflows.mkdir(parents=True)
    (workflows / "test.yml").write_text(
        textwrap.dedent(
            """\
            name: Tests
            on: [push]
            jobs:
              test:
                runs-on: ubuntu-24.04
                steps:
                  - name: Run
                    run: poetry run pytest -m "not newmarker and not handrun" -q
            """
        ),
        encoding="utf-8",
    )
    return root


class TestCheckEndToEnd:
    def test_fails_on_a_test_with_a_marker_no_job_selects(self, check, tmp_path, capsys):
        root = _project(tmp_path, readme_markers="- `handrun`: needs a device")
        assert check.main(["--root", str(root)]) == 1
        err = capsys.readouterr().err
        assert "tests/test_sample.py::test_new" in err
        assert "test_by_hand" not in err
        assert "test_plain" not in err

    def test_passes_when_the_marker_is_on_the_hand_list(self, check, tmp_path, capsys):
        root = _project(tmp_path, readme_markers="- `handrun`: needs a device\n- `newmarker`: needs a device too")
        assert check.main(["--root", str(root)]) == 0
        assert "All 3 tests are selected by a job (2 run by hand" in capsys.readouterr().out

    def test_fails_on_a_test_file_that_cannot_be_collected(self, check, tmp_path, capsys):
        root = _project(tmp_path, readme_markers="- `handrun`: x\n- `newmarker`: y")
        (root / "tests" / "test_broken.py").write_text("import a_module_that_does_not_exist\n", encoding="utf-8")
        assert check.main(["--root", str(root)]) == 1
        assert "failed to collect" in capsys.readouterr().err
