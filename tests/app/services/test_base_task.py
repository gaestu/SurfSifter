"""What ``BaseTask.run`` reports for each way a task can end.

``finished`` is reported exactly once in every case. A holder of the task
(for example ``MainWindow._case_load_tasks``) drops it at ``finished``; a
second report of a cancelled task used to arrive after that (follow-up to
issue #84).
"""
from __future__ import annotations

from typing import Any, List

import pytest

from app.services.workers import BaseTask, TaskCancelled


class _Task(BaseTask):
    def __init__(self, outcome: str) -> None:
        super().__init__()
        self.outcome = outcome

    def run_task(self) -> Any:
        if self.outcome == "cancelled":
            self.cancel()
            self.raise_if_cancelled()
        if self.outcome == "error":
            raise ValueError("boom")
        return "value"


def _run(outcome: str) -> List[tuple]:
    """Run the task in this thread and return its reports in order."""
    task = _Task(outcome)
    reports: List[tuple] = []
    task.signals.result.connect(lambda value: reports.append(("result", value)))
    task.signals.error.connect(lambda error, _traceback: reports.append(("error", error)))
    task.signals.finished.connect(lambda: reports.append(("finished",)))
    task.run()
    return reports


def test_result_then_finished_once() -> None:
    assert _run("result") == [("result", "value"), ("finished",)]


def test_error_then_finished_once() -> None:
    assert _run("error") == [("error", "boom"), ("finished",)]


def test_cancelled_task_reports_only_finished_once() -> None:
    assert _run("cancelled") == [("finished",)]


def test_cancel_is_raised_by_the_check() -> None:
    task = _Task("result")
    task.raise_if_cancelled()
    task.cancel()
    with pytest.raises(TaskCancelled):
        task.raise_if_cancelled()
