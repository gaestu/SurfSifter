"""No tab shutdown ends a worker with ``terminate()`` (issue #185).

The workers of the tabs use database connections. A thread ended with
``terminate()`` inside a statement keeps the lock of its SQLite connection,
so a ``shutdown`` method waits for a worker and keeps one that does not end
in time (``wait_or_retire``). The scan reads every ``shutdown`` method of
``src/app/features`` with the functions defined inside it; it does not
follow calls to other methods.
"""
from __future__ import annotations

import ast
from pathlib import Path
from typing import List

FEATURES = Path(__file__).resolve().parents[2] / "src" / "app" / "features"


def _terminate_calls_in_shutdowns(source: str, name: str) -> List[str]:
    found = []
    for node in ast.walk(ast.parse(source, filename=name)):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == "shutdown":
            for inner in ast.walk(node):
                if (
                    isinstance(inner, ast.Call)
                    and isinstance(inner.func, ast.Attribute)
                    and inner.func.attr == "terminate"
                ):
                    found.append(f"{name}:{inner.lineno}")
    return found


def test_the_scan_finds_a_terminate_in_a_shutdown():
    source = (
        "class Tab:\n"
        "    def shutdown(self):\n"
        "        def stop(worker):\n"
        "            worker.terminate()\n"
        "        stop(self.worker)\n"
        "    def cancel(self):\n"
        "        self.worker.terminate()\n"
    )
    assert _terminate_calls_in_shutdowns(source, "tab.py") == ["tab.py:4"]


def test_no_tab_shutdown_calls_terminate():
    paths = sorted(FEATURES.rglob("*.py"))
    assert paths
    found = []
    for path in paths:
        found += _terminate_calls_in_shutdowns(
            path.read_text(encoding="utf-8"), str(path.relative_to(FEATURES))
        )
    assert found == []
