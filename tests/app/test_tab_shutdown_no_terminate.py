"""No code under ``src/app`` calls ``.terminate()`` on anything (issues #185, #202).

The workers of the tabs and dialogs use database connections. A thread ended
with ``terminate()`` inside a statement keeps the lock of its SQLite
connection, so a worker that is told to stop is waited for and kept until it
ends when it does not end in time (``wait_or_retire``): in a ``shutdown``
method (#185) and on Cancel or close (#202). The scan reads every ``.py`` file
under ``src/app`` and finds each call written as
``<expression>.terminate(...)``, wherever it is; a ``terminate`` reached
another way (``getattr``, a signal connected to ``worker.terminate``) is not
seen. It cannot tell the object it is called on, so a ``terminate()`` of
something that is not a thread (a subprocess, for example) is found as well.
"""
from __future__ import annotations

import ast
from pathlib import Path
from typing import List

APP = Path(__file__).resolve().parents[2] / "src" / "app"


def _terminate_calls(source: str, name: str) -> List[str]:
    lines = sorted(
        node.lineno
        for node in ast.walk(ast.parse(source, filename=name))
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "terminate"
    )
    return [f"{name}:{line}" for line in lines]


def test_the_scan_finds_a_terminate_in_and_outside_a_shutdown():
    source = (
        "class Tab:\n"
        "    def shutdown(self):\n"
        "        def stop(worker):\n"
        "            worker.terminate()\n"
        "        stop(self.worker)\n"
        "    def cancel(self):\n"
        "        self.worker.terminate()\n"
        "\n"
        "def stop(worker):\n"
        "    if not worker.wait(1000):\n"
        "        worker.terminate()\n"
    )
    assert _terminate_calls(source, "tab.py") == ["tab.py:4", "tab.py:7", "tab.py:11"]


def test_no_code_under_src_app_calls_terminate():
    paths = sorted(APP.rglob("*.py"))
    assert paths
    found = []
    for path in paths:
        found += _terminate_calls(path.read_text(encoding="utf-8"), str(path.relative_to(APP)))
    assert found == []
