"""``run_streamed`` sees a cancel also while the program writes nothing (issue #190).

Before, it asked ``is_cancelled()`` only when the program wrote a line, so a
program that worked silently ran to its end after Cancel. Now a cancel ends
the program within seconds: terminate, kill after ``cancel_wait``, and wait,
so that no process is left when ``run_streamed`` returns.

The programs are small Python scripts run with the interpreter of the tests.
"""
from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

import pytest

from extractors._shared import tool_calls
from extractors._shared.tool_calls import CANCELLED, ToolCallLog, run_streamed

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")

SILENT = "import time\ntime.sleep(60)\n"

# Ignores SIGTERM; says so on stdout, then writes nothing
IGNORES_TERM = (
    "import signal, sys, time\n"
    "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
    "print('ready', flush=True)\n"
    "time.sleep(60)\n"
)

# Closes its stdout and goes on running
CLOSES_STDOUT = "import os, time\nos.close(1)\ntime.sleep(60)\n"

QUICK = "print('one', flush=True)\nprint('two', flush=True)\n"


@pytest.fixture
def started(monkeypatch) -> list:
    """The processes ``run_streamed`` starts."""
    processes: list = []
    real_popen = subprocess.Popen

    class RecordingPopen(real_popen):  # type: ignore[misc, valid-type]
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            processes.append(self)

    monkeypatch.setattr(tool_calls.subprocess, "Popen", RecordingPopen)
    yield processes
    for process in processes:
        if process.poll() is None:
            process.kill()
            process.wait()


def _call(tmp_path: Path, script: str):
    path = tmp_path / "stand_in.py"
    path.write_text(script)
    return ToolCallLog.records_only().start(
        "stand_in", [sys.executable, str(path)], path=sys.executable, version=None,
    )


def _cancel_after(seconds: float):
    deadline = time.monotonic() + seconds
    return lambda: time.monotonic() >= deadline


def test_a_program_that_writes_nothing_is_ended_by_a_cancel(tmp_path, started):
    call = _call(tmp_path, SILENT)
    begin = time.monotonic()

    ended = run_streamed(call, on_line=lambda line: None, is_cancelled=_cancel_after(0.5))

    assert time.monotonic() - begin < 5
    assert ended.cancelled is True
    assert call.status == CANCELLED
    assert call.details["stopped"] == "terminated after Cancel"
    # No process is left
    (process,) = started
    assert process.poll() is not None
    assert ended.exit_code == process.returncode < 0


def test_a_program_that_ignores_terminate_is_killed_after_cancel_wait(tmp_path, started):
    call = _call(tmp_path, IGNORES_TERM)
    lines: list = []

    ended = run_streamed(
        call,
        on_line=lines.append,
        # Cancel once the program has ignored SIGTERM and writes nothing
        is_cancelled=lambda: bool(lines),
        cancel_wait=0.5,
    )

    assert lines == ["ready\n"]
    assert ended.cancelled is True
    (process,) = started
    assert process.poll() is not None
    assert ended.exit_code == -9


def test_a_program_that_closed_its_stdout_is_ended_by_a_cancel(tmp_path, started):
    call = _call(tmp_path, CLOSES_STDOUT)
    begin = time.monotonic()

    ended = run_streamed(call, on_line=lambda line: None, is_cancelled=_cancel_after(0.5))

    assert time.monotonic() - begin < 5
    assert ended.cancelled is True
    (process,) = started
    assert process.poll() is not None


def test_without_a_cancel_every_line_arrives_and_the_exit_code_is_kept(tmp_path, started):
    call = _call(tmp_path, QUICK)
    lines: list = []

    ended = run_streamed(call, on_line=lines.append, is_cancelled=lambda: False)

    assert lines == ["one\n", "two\n"]
    assert (ended.cancelled, ended.exit_code, call.status) == (False, 0, "success")
    (process,) = started
    assert process.returncode == 0


def test_an_error_of_on_line_kills_the_program_and_is_raised(tmp_path, started):
    call = _call(tmp_path, IGNORES_TERM)

    def fail(line):
        raise ValueError("bad line")

    with pytest.raises(ValueError, match="bad line"):
        run_streamed(call, on_line=fail, is_cancelled=lambda: False)

    (process,) = started
    assert process.poll() is not None
    assert call.status == "error"
