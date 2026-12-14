"""
Background check of Relink Image (#41).

Reads the selected image only: its identity record, its partitions and all
its media data for MD5 and SHA-1. Nothing is written; the main window
stores the new path after a check that passed, on the GUI thread.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional

from app.services.workers import BaseTask, TaskCancelled
from core.evidence_fs import find_ewf_segments, list_ewf_partitions
from core.ewf_identity import (
    HashCancelled,
    RelinkCheck,
    check_relink,
    hash_ewf_media,
    parse_identity,
    read_ewf_identity,
)
from core.logging import get_logger

LOGGER = get_logger("app.services.relink_image_worker")


@dataclass(frozen=True)
class RelinkCheckConfig:
    """What the check compares: the row of the evidence and the selected image."""

    evidence: Dict[str, Any]  # CaseDataAccess.get_evidence
    image_path: Path  # first segment of the selected image


class RelinkImageCheckTask(BaseTask):
    """Check that the selected image is the image of the evidence.

    ``signals.result`` carries a ``core.ewf_identity.RelinkCheck``. A cancel
    ends the task without a result (``TaskCancelled``).
    """

    def __init__(self, config: RelinkCheckConfig) -> None:
        super().__init__()
        self.config = config
        self._last_percent = -1

    def _on_hash_progress(self, done: int, total: int) -> None:
        percent = int(done * 100 / total) if total else 100
        if percent == self._last_percent:
            return
        self._last_percent = percent
        self.report_progress(
            percent,
            f"Computing MD5 and SHA-1 of the media data: {done:,} of {total:,} bytes",
        )

    def run_task(self) -> RelinkCheck:
        image_path = self.config.image_path
        evidence = self.config.evidence
        self.report_progress(0, "Reading the image record…")
        segments = find_ewf_segments(image_path)
        found_size = image_path.stat().st_size
        found_identity = read_ewf_identity(segments)
        self.raise_if_cancelled()

        self.report_progress(0, "Reading the partitions…")
        found_partitions: Optional[list] = None
        partition_error = ""
        if evidence.get("partition_info"):
            try:
                found_partitions = list_ewf_partitions(segments)
            except Exception as exc:  # the comparison says it was not compared
                LOGGER.warning("Partitions of %s could not be read: %s", image_path, exc)
                partition_error = str(exc)
        self.raise_if_cancelled()

        try:
            computed = hash_ewf_media(
                segments, progress=self._on_hash_progress, cancelled=self.is_cancelled
            )
        except HashCancelled:
            raise TaskCancelled() from None

        recorded_size = evidence.get("size")
        return check_relink(
            recorded_size=int(recorded_size) if recorded_size is not None else None,
            recorded_partition_info=evidence.get("partition_info"),
            recorded_identity=parse_identity(evidence.get("ewf_info_json")),
            found_size=found_size,
            found_partitions=found_partitions,
            found_identity=found_identity,
            computed_hashes=computed,
            partition_error=partition_error,
        )

