"""The process of the application ends cleanly while a kept tab worker still runs (issue #185).

A tab worker that does not stop in the wait of its tab is kept until it ends
(``wait_or_retire``). When the application ends while it still runs, Python
would destroy its thread object, and Qt then ends the process with an error.
Each case runs in a process of its own, because the fault ends the process.
"""
from __future__ import annotations

import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]

SCRIPT = textwrap.dedent(
    """
    import sys
    import threading

    from PySide6.QtCore import QCoreApplication, QThread

    qt_app = QCoreApplication([])

    import app.main as main_module
    from app.services.query_loader import wait_or_retire

    release = threading.Event()

    class Worker(QThread):
        def run(self):
            release.wait(5)

    keep = sys.argv[1] == "keep"
    worker = Worker()
    worker.start()
    if keep:
        assert not wait_or_retire(worker, 50, "Worker")
    else:
        release.set()
        assert wait_or_retire(worker, 5000, "Worker")
    del worker
    exit_code = main_module._end_process(7) if sys.argv[2] == "end" else 7
    print("after _end_process", flush=True)
    sys.exit(exit_code)
    """
)


def _run(*args: str) -> subprocess.CompletedProcess:
    env = dict(os.environ, QT_QPA_PLATFORM="offscreen", PYTHONPATH=os.pathsep.join([str(ROOT / "src"), str(ROOT)]))
    return subprocess.run(
        [sys.executable, "-c", SCRIPT, *args],
        cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=120,
    )


def test_the_process_ends_with_its_exit_code_while_a_kept_worker_runs() -> None:
    result = _run("keep", "end")

    assert result.returncode == 7, result.stderr
    assert "Destroyed while thread" not in result.stderr
    assert "after _end_process" not in result.stdout  # ended at once
    # The log line is written out before the process ends
    assert "Tab workers are still running at exit" in result.stderr


def test_without_a_kept_worker_the_exit_code_is_returned() -> None:
    result = _run("none", "end")

    assert result.returncode == 7, result.stderr
    assert "after _end_process" in result.stdout


@pytest.mark.skipif(sys.platform == "win32", reason="the abort is reported differently")
def test_without_it_qt_ends_the_process() -> None:
    """The fault ``_end_process`` is for; when this fails, it may no longer be needed."""
    result = _run("keep", "return")

    assert result.returncode != 0
    assert "Destroyed while thread" in result.stderr
