"""
The reason "cannot run" when the check of an extractor raised (issue #220).

``can_run_extraction`` and ``can_run_ingestion`` answer whether an extractor
can run. A check that raises instead gives this text as the reason: Run
Extraction, Ingest Results and the extraction orchestrator answer "cannot
run" with it, and Run All and the case-wide run count the extractor as
failed with it and go on with the next one.
"""
from __future__ import annotations

__all__ = ["check_failed_reason", "error_text"]


def error_text(error: BaseException) -> str:
    """
    The type and the text of ``error`` on one line.

    The text can come from the evidence or from a file of the case, and goes
    to a log line, a box and the summary of a run.
    """
    text = " ".join(str(error).split())
    return f"{type(error).__name__}: {text}" if text else type(error).__name__


def check_failed_reason(error: BaseException) -> str:
    """The reason "cannot run" for a check that raised ``error``."""
    return f"The check whether it can run failed: {error_text(error)}"
