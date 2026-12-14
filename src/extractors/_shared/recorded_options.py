"""
Options that the manifest of a run records and the ingestion no longer reads
(issue #162).

The browser extractors have no options: a run and its ingestion use fixed
values. The manifest of a run of an earlier version can record other values
(for example Browser Storage without deleted records). The ingestion uses
its fixed values for such a run too, and says so in the run log.
"""
from __future__ import annotations

from typing import Any, Dict

__all__ = ["log_recorded_options"]


def log_recorded_options(callbacks, manifest_data: Dict[str, Any], used: Dict[str, Any]) -> None:
    """
    One info line in the run log if the manifest of the run records other
    option values than the fixed ones the ingestion uses: a run of an
    earlier version could have other ones. Nothing if they agree.

    Args:
        callbacks: Extractor callbacks (``on_log``)
        manifest_data: Manifest of the run; its ``config`` holds the values
            the run recorded
        used: The option values the ingestion uses, by their manifest key
    """
    recorded = manifest_data.get("config")
    if not isinstance(recorded, dict):
        return
    differing = [
        f"{key} {recorded[key]!r} (used: {value!r})"
        for key, value in used.items()
        if key in recorded and recorded[key] != value
    ]
    if differing:
        callbacks.on_log(
            "The manifest of the run records other options than this version uses: "
            + ", ".join(differing),
            "info",
        )
