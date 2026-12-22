"""Stored paths of extracted files in the extractors (#174).

The rule and the path functions are in ``core.extracted_paths``; this module
adds what an ingestion does when a file that its manifest names is missing.

Pattern of an ingestion, before it deletes or writes anything::

    missing = missing_files((entry.get("extracted_path") for entry in files), output_dir)
    if missing:
        report_missing_files(
            callbacks, missing,
            extractor_name=self.metadata.name, evidence_id=evidence_id,
            evidence_label=config.get("evidence_label", ""), run_id=run_id,
        )
        return {...}  # the counts of an ingestion that wrote nothing

and then, per file::

    path = resolve_stored_path(entry["extracted_path"], output_dir)
    # the inventory row gets extracted_path=inventory_path(path, output_dir)
"""
from __future__ import annotations

from typing import Sequence

from core.extracted_paths import (
    MissingFile,
    inventory_path,
    missing_files,
    resolve_stored_path,
    stored_path,
)
from core.ingestion_status import IngestionStatus
from core.logging import get_logger

LOGGER = get_logger("extractors._shared.extracted_paths")

__all__ = [
    "MissingFile",
    "inventory_path",
    "missing_files",
    "report_missing_files",
    "resolve_stored_path",
    "stored_path",
]


def report_missing_files(
    callbacks,
    missing: Sequence[MissingFile],
    *,
    extractor_name: str,
    evidence_id: int,
    evidence_label: str,
    run_id: str,
) -> None:
    """
    Report files that the manifest names and that are not there.

    Each file goes through ``callbacks.on_error``; the run is recorded as
    ``error`` in the statistics. The caller then returns without changing
    the database, so the rows of an earlier ingestion stay.
    """
    for item in missing:
        LOGGER.error("%s (%s)", item.message(), item.details())
        callbacks.on_error(item.message(), item.details())
    try:
        from core.statistics_collector import StatisticsCollector

        collector = StatisticsCollector.get_instance()
    except Exception:
        collector = None
    if collector is None:
        return
    try:
        collector.continue_run(evidence_id, evidence_label, extractor_name, run_id)
        collector.report_failed(evidence_id, extractor_name, files=len(missing))
        collector.finish_run(evidence_id, extractor_name, status=IngestionStatus.ERROR)
    except Exception as exc:  # the statistics must not hide the error itself
        LOGGER.warning("Could not record the failed ingestion of %s: %s", extractor_name, exc)
