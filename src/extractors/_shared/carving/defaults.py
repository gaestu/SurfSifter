"""Defaults of the settings that the carvers have in common (bulk_extractor, SwiftBeaver)."""
from __future__ import annotations

import os

# "reuse" or "overwrite": what an extraction does with the output of an earlier one
OUTPUT_REUSE_POLICY = "reuse"


def cpu_count() -> int:
    return os.cpu_count() or 4


def thread_count() -> int:
    """Threads of the tool when none are set: two cores are left free, 16 at most."""
    return max(1, min(cpu_count() - 2, 16))
