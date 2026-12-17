"""The process of the application ends cleanly while a kept tab worker still runs (issue #185).

A tab worker that does not stop in the wait of its tab is kept until it ends
(``wait_or_retire``). When the application ends while it still runs, Python
would destroy its thread object, and Qt then ends the process with an error.
Each case runs in a process of its own, because the fault ends the process.

A cancelled extraction or ingestion worker that still runs is such a kept
worker (issue #203). A task of the thread pool that still runs is waited for
before the process ends, while its signal objects still exist (issue #203).
"""
from __future__ import annotations

import os
import sqlite3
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
    if sys.argv[1] == "extraction":
        # As the Extractors tab stops its extraction and ingestion workers
        # when the window closes; the wait of the tab, 50 ms instead of 1 s
        from types import SimpleNamespace

        import app.features.extraction.tab as extraction_module

        extraction_module.wait_or_retire = lambda thread, timeout_ms, name: wait_or_retire(thread, 50, name)
        tab = SimpleNamespace(_active_workers={"held_extractor": worker})
        extraction_module.ExtractionTab.cancel_active_extraction(tab)
        assert worker.isRunning()
        del tab
    elif keep:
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


POOL_SCRIPT = textwrap.dedent(
    """
    import sqlite3
    import sys
    import threading

    from PySide6.QtCore import QCoreApplication, QThreadPool

    qt_app = QCoreApplication([])

    import app.main as main_module
    from app.services.workers import BaseTask

    db_file = sys.argv[2]
    started = threading.Event()
    never = threading.Event()

    class Task(BaseTask):
        def run_task(self):
            conn = sqlite3.connect(db_file)
            conn.execute("CREATE TABLE written (step TEXT)")
            conn.commit()
            started.set()
            # Still running when the event loop of the application has ended
            never.wait(1.5)
            # As a download run reports each download before it writes its rows
            self.signals.progress.emit(100, "last rows")
            conn.execute("INSERT INTO written VALUES ('last rows')")
            conn.commit()
            conn.close()
            return "done"

    task = Task()
    QThreadPool.globalInstance().start(task)
    assert started.wait(30)
    def finish_close():
        # As MainWindow.finish_close: called when the task has ended
        print("close finished after the task:", task.run_ended(), flush=True)

    exit_code = main_module._end_process(7, finish_close) if sys.argv[1] == "end" else 7
    print("task ended:", task.run_ended(), flush=True)
    sys.exit(exit_code)
    """
)


def _run(*args: str, script: str = SCRIPT) -> subprocess.CompletedProcess:
    env = dict(os.environ, QT_QPA_PLATFORM="offscreen", PYTHONPATH=os.pathsep.join([str(ROOT / "src"), str(ROOT)]))
    return subprocess.run(
        [sys.executable, "-c", script, *args],
        cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=120,
    )


def _written(db_file: Path) -> list:
    conn = sqlite3.connect(db_file)
    try:
        return conn.execute("SELECT step FROM written").fetchall()
    finally:
        conn.close()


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


def test_the_process_ends_with_its_exit_code_while_a_cancelled_extraction_runs() -> None:
    """Issue #203: the Extractors tab hands it to the kept workers, so the process ends at once."""
    result = _run("extraction", "end")

    assert result.returncode == 7, result.stderr
    assert "Destroyed while thread" not in result.stderr
    assert "after _end_process" not in result.stdout
    assert "Tab workers are still running at exit" in result.stderr


def test_a_pool_task_that_still_runs_is_waited_for_and_finishes_its_writes(tmp_path) -> None:
    """Issue #203: its connection was left open, and what it emits does not fail."""
    db_file = tmp_path / "task.sqlite"

    result = _run("end", str(db_file), script=POOL_SCRIPT)

    assert result.returncode == 7, result.stderr
    assert "task ended: True" in result.stdout
    # The audit logs and connections are closed only then (MainWindow.finish_close)
    assert "close finished after the task: True" in result.stdout
    assert _written(db_file) == [("last rows",)]
    assert "Background tasks are still running at exit" in result.stderr
    assert "has been deleted" not in result.stderr


def test_without_the_wait_what_a_pool_task_emits_at_its_end_fails(tmp_path) -> None:
    """The fault the wait in ``_end_process`` is for; when this fails, it may no longer be needed.

    Qt waits for the task when the process ends, but the signal objects are
    deleted before: the task fails at its next signal and writes no more.
    """
    db_file = tmp_path / "task.sqlite"

    result = _run("return", str(db_file), script=POOL_SCRIPT)

    assert "task ended: False" in result.stdout
    assert "has been deleted" in result.stderr
    assert _written(db_file) == []

