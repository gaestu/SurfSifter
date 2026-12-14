"""Let the worker threads of the application end before a test process ends.

Qt ends the process ("QThread: Destroyed while thread is still running",
exit status 134) when a ``QThread`` object is destroyed while its thread
runs. At the end of a test process Python destroys every object that is left,
also a thread a test stopped without waiting for it (the application keeps
such a thread until it has ended, see ``app.services.query_loader``). The
process then ended with an error after all its tests had passed: seen in
about 1 of 35 runs of ``tests/gui/app/test_urls_async_loading.py`` on its
own, and in a run with ``-n`` it is a worker that "crashed".

At the end of the session this plugin waits for every ``QThread`` that still
runs, and names the classes it waited for. It does nothing when
``PySide6.QtCore`` was never imported.
"""
from __future__ import annotations

import gc
import sys
from typing import Any, List

# Longest wait for one thread. A thread that runs longer was not told to stop;
# the process then ends as before.
WAIT_MS = 10_000


def _running_threads(qt_core: Any) -> List[Any]:
    threads = []
    for obj in gc.get_objects():
        try:
            # By the type, not with isinstance(): a mock with a QThread spec is no thread
            if issubclass(type(obj), qt_core.QThread) and obj.isRunning() is True:
                threads.append(obj)
        except Exception:  # an object whose Qt part is already deleted
            continue
    return threads


def pytest_sessionfinish(session: Any) -> None:
    qt_core = sys.modules.get("PySide6.QtCore")
    if qt_core is None:
        return
    current = qt_core.QThread.currentThread()
    waited, still_running = [], []
    for thread in _running_threads(qt_core):
        if thread is current or thread == current:
            continue
        name = type(thread).__name__
        (waited if thread.wait(WAIT_MS) else still_running).append(name)
    reporter = session.config.pluginmanager.get_plugin("terminalreporter")
    if reporter is None:
        return
    if waited:
        reporter.write_line(
            f"Waited for threads still running at the end of the tests: {', '.join(sorted(waited))}"
        )
    if still_running:
        reporter.write_line(
            f"Threads still running after {WAIT_MS} ms: {', '.join(sorted(still_running))}", red=True
        )
