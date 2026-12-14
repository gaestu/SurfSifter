"""File List tab: a filter worker whose thread still runs is not destroyed.

``FileListFilterLoadWorker`` emits its result from ``run()``. The tab handled
the result by dropping its only reference to the worker; when ``run()`` had
not returned yet, the thread object was destroyed while its thread ran, and
Qt ended the process ("QThread: Destroyed while thread is still running").
On a busy machine this happened in about two of 1,200 GUI tests.

The tests hold the worker's thread in ``run()`` after the result was emitted,
and keep a reference of their own, so a tab that drops the worker fails the
assertion and does not end the test run.
"""
from __future__ import annotations

import threading
import time
from typing import List

import pytest

from app.data import CaseDataAccess, discard_case_stats_cache
from app.features.file_list import FileListTab
from app.features.file_list.tab import FileListFilterLoadWorker
from tests.fixtures.file_list_fixtures import build_file_list_fixture_case

pytestmark = pytest.mark.gui_offscreen

TIMEOUT_MS = 10000


@pytest.fixture
def held_workers(monkeypatch):
    """Every filter worker stays in ``run()`` after its result, until ``release`` is set."""
    release = threading.Event()
    workers: List[FileListFilterLoadWorker] = []
    real_run = FileListFilterLoadWorker.run

    def run_and_stay(self):
        workers.append(self)
        real_run(self)
        self.result_emitted = True
        release.wait(TIMEOUT_MS / 1000)

    monkeypatch.setattr(FileListFilterLoadWorker, "run", run_and_stay)
    yield workers, release
    release.set()
    for worker in workers:
        worker.wait(TIMEOUT_MS)


@pytest.fixture
def tab(qtbot, tmp_path, held_workers):
    case = build_file_list_fixture_case(tmp_path / "case", rows=10, tag_every=4, match_every=5)
    discard_case_stats_cache(case.case_db_path)
    data = CaseDataAccess(case.case_folder, case.case_db_path)
    tab = FileListTab(case.case_folder, case.evidence_id, case.case_db_path, defer_load=True)
    qtbot.addWidget(tab)
    tab.set_case_data(data)
    yield tab
    held_workers[1].set()
    tab.shutdown()
    data.close()
    discard_case_stats_cache(case.case_db_path)


def _wait_lists(qtbot, tab) -> None:
    qtbot.waitUntil(lambda: tab._filter_worker is None and tab.tags_combo.isEnabled(), timeout=TIMEOUT_MS)


def test_worker_is_kept_while_its_thread_runs_after_the_result(qtbot, tab, held_workers):
    workers, release = held_workers

    tab._perform_deferred_load()
    _wait_lists(qtbot, tab)

    (worker,) = workers
    assert worker.isRunning()
    assert worker in tab._ended_filter_workers

    release.set()
    assert worker.wait(TIMEOUT_MS)
    # The next load forgets the workers whose thread has ended
    tab._load_data()
    _wait_lists(qtbot, tab)
    assert worker not in tab._ended_filter_workers


def test_worker_replaced_by_a_new_load_is_kept_while_its_thread_runs(qtbot, tab, held_workers):
    workers, release = held_workers

    tab._perform_deferred_load()
    qtbot.waitUntil(lambda: len(workers) == 1, timeout=TIMEOUT_MS)
    tab._load_data()  # cancels the first load while its thread runs

    first = workers[0]
    assert first.isRunning()
    assert first in tab._ended_filter_workers
    assert tab._filter_worker is not first

    release.set()
    _wait_lists(qtbot, tab)


def test_shutdown_waits_for_the_kept_workers(qtbot, tab, held_workers):
    workers, release = held_workers

    tab._perform_deferred_load()
    _wait_lists(qtbot, tab)
    (worker,) = workers
    assert worker.isRunning()

    threading.Timer(0.2, release.set).start()
    tab.shutdown()

    assert not worker.isRunning()
    assert tab._ended_filter_workers == []


def test_result_of_a_replaced_worker_is_not_shown_and_releases_nothing(qtbot, tab, held_workers, monkeypatch):
    """A result that is on its way when a new load starts arrives after the disconnect."""
    workers, release = held_workers
    rows_loaded = []
    monkeypatch.setattr(tab, "_on_filters_changed", lambda: rows_loaded.append(1))

    tab._perform_deferred_load()
    # Without the event loop: the result of the first worker stays on its way
    deadline = time.monotonic() + TIMEOUT_MS / 1000
    while not (workers and getattr(workers[0], "result_emitted", False)):
        assert time.monotonic() < deadline
        time.sleep(0.01)
    tab._load_data()
    second = tab._filter_worker
    assert second is not workers[0]

    _wait_lists(qtbot, tab)
    qtbot.wait(100)

    assert rows_loaded == [1]  # the lists of the second load only
    assert second not in tab._ended_filter_workers or second.isRunning()
    release.set()


def test_shutdown_disconnects_the_kept_workers(qtbot, tab, held_workers, monkeypatch):
    workers, release = held_workers
    handled = []

    tab._perform_deferred_load()
    _wait_lists(qtbot, tab)
    (worker,) = workers
    monkeypatch.setattr(tab, "_on_filters_changed", lambda: handled.append("loaded"))

    threading.Timer(0.2, release.set).start()
    tab.shutdown()
    worker.finished.emit({})  # a late result of a kept worker
    qtbot.wait(100)

    assert handled == []
