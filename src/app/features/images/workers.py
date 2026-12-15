"""
Images feature workers.

Provides QThread workers for background image operations, and the task of
Compute Missing Hashes on the thread pool.

Extracted from features/images/tab.py
ClusterLoadWorker now uses clustering module instead of CaseDataAccess.cluster_images()
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import TYPE_CHECKING, Optional

from PySide6.QtCore import QThread, Signal

from app.features.images.clustering import cluster_counts, load_clusters
from app.services.workers import BaseTask
from core.logging import get_logger

if TYPE_CHECKING:
    from app.data.case_data import CaseDataAccess
    from core.audit_logging import EvidenceLogger

logger = get_logger(__name__)


class ClusterLoadWorker(QThread):
    """Background worker for loading image clusters.

    Uses clustering.load_clusters() instead of CaseDataAccess.cluster_images().

    ``finished`` carries the clusters, the number of images compared, the
    number of images of the evidence without a perceptual hash (#165) and
    the number of images whose hash is not valid, which are not compared
    and are in no cluster (#192).
    """

    finished = Signal(list, int, int, int)
    error = Signal(str)

    def __init__(self, case_data: "CaseDataAccess", evidence_id: int, threshold: int = 10):
        super().__init__()
        self.case_data = case_data
        self.evidence_id = evidence_id
        self.threshold = threshold

    def run(self):
        try:
            load = load_clusters(self.case_data, int(self.evidence_id), threshold=self.threshold)
            compared, not_valid = cluster_counts(load)
            without_phash = self.case_data.count_images_without_phash(int(self.evidence_id))
            self.finished.emit(load.clusters, compared, without_phash, not_valid)
        except Exception as e:
            logger.warning(f"ClusterLoadWorker error: {e}")
            self.error.emit(str(e))


class ImageFilterLoadWorker(QThread):
    """Background worker for loading image filter dropdown data."""

    finished = Signal(dict)
    MAX_EXTENSIONS = 100
    MAX_SOURCES = 50

    def __init__(self, case_data: "CaseDataAccess", evidence_id: int):
        super().__init__()
        self.case_data = case_data
        self.evidence_id = evidence_id

    def run(self):
        try:
            result = {
                "sources": [],
                "extensions": [],
                "extension_count": 0,
                "extensions_truncated": False,
                "hash_matches": [],
                "tags": [],
                "total_images": 0,
                "missing_phash": 0,
            }

            if hasattr(self.case_data, "list_image_sources_counts"):
                sources = self.case_data.list_image_sources_counts(int(self.evidence_id))
                result["sources"] = sources[:self.MAX_SOURCES]
                result["total_images"] = sum(count or 0 for _, count in sources)
            else:
                sources = [(src, None) for src in self.case_data.list_image_sources(int(self.evidence_id))]
                result["sources"] = sources[:self.MAX_SOURCES]

            if hasattr(self.case_data, "list_image_extensions_counts"):
                extensions = self.case_data.list_image_extensions_counts(int(self.evidence_id))
                result["extension_count"] = len(extensions)
                result["extensions"] = extensions[:self.MAX_EXTENSIONS]
                result["extensions_truncated"] = len(extensions) > self.MAX_EXTENSIONS

            if hasattr(self.case_data, "list_hash_match_lists"):
                result["hash_matches"] = self.case_data.list_hash_match_lists(int(self.evidence_id))

            tags = self.case_data.list_tags(self.evidence_id)
            result["tags"] = tags

            # Images without a perceptual hash, for the hint of the tab (#164)
            if hasattr(self.case_data, "count_images_without_phash"):
                result["missing_phash"] = self.case_data.count_images_without_phash(int(self.evidence_id))

            self.finished.emit(result)

        except Exception as e:
            logger.warning(f"ImageFilterLoadWorker error: {e}")
            self.finished.emit({
                "sources": [],
                "extensions": [],
                "extension_count": 0,
                "extensions_truncated": False,
                "hash_matches": [],
                "tags": [],
                "total_images": 0,
                "missing_phash": 0,
            })


# -----------------------------------------------------------------------------
# Compute Missing Hashes (issue #164)
# -----------------------------------------------------------------------------


def _images(count: int) -> str:
    return f"{count:,} image" if count == 1 else f"{count:,} images"


@dataclass
class MissingPhashResult:
    """What a run of Compute Missing Hashes did.

    Attributes:
        total: Images of the evidence without a perceptual hash when the run started
        computed: Hashes computed and written
        not_found: Images whose copy was not found in the evidence's folder of the
            case, or whose path could not be checked (an ``OSError`` or
            ``ValueError`` of the lookup)
        differs: Images whose copy is found and is not the stored picture
            (the SHA-256 of the copy differs from the image's ``sha256``), and
            images whose copy is found and that have no ``sha256`` to compare
            (their copy is then not read); nothing is written
        not_readable: Images whose copy could not be read (``OSError``), could
            not be read as a picture or is larger than the pixel limit
            (``compute_phash`` returned None)
        skipped: Images that had a hash or were gone when their hash was to
            be written (written by something else in the meantime); not changed
        cancelled: The run was cancelled; the hashes written before are kept
        error: The error that ended the run, or empty
    """

    total: int = 0
    computed: int = 0
    not_found: int = 0
    differs: int = 0
    not_readable: int = 0
    skipped: int = 0
    cancelled: bool = False
    error: str = ""

    def log_line(self) -> str:
        """The line for the evidence log (also the ``stdout`` of the process log row)."""
        line = (
            f"Compute Missing Hashes: {_images(self.total)} without a perceptual hash; "
            f"computed {self.computed:,}, copy not found {self.not_found:,}, "
            f"copy differs {self.differs:,}, not readable or too large {self.not_readable:,}"
        )
        if self.skipped:
            line += f", left as they were {self.skipped:,}"
        if self.cancelled:
            line += "; cancelled"
        if self.error:
            line += f"; stopped by an error: {self.error}"
        return line

    def message(self) -> str:
        """The message shown when the run has ended or was cancelled."""
        if self.total == 0:
            return "No image of this evidence is without a perceptual hash."
        if self.cancelled:
            lines = [
                f"Cancelled. The perceptual hash of {self.computed:,} of {_images(self.total)} "
                "was computed before; these hashes are kept."
            ]
        else:
            lines = [f"Computed the perceptual hash of {self.computed:,} of {_images(self.total)}."]
        if self.not_found:
            lines.append(
                f"{_images(self.not_found)}: the copy was not found in the case folder "
                "(or its path could not be checked)."
            )
        if self.differs:
            lines.append(
                f"{_images(self.differs)}: the copy in the case folder is not the stored picture "
                "(its SHA-256 differs, or the image has no SHA-256 to compare)."
            )
        if self.not_readable:
            lines.append(
                f"{_images(self.not_readable)}: the copy could not be read, could not be read "
                "as a picture, or is too large."
            )
        if self.skipped:
            lines.append(
                f"{_images(self.skipped)}: given a hash or removed by other work in the meantime; not changed."
            )
        return "\n\n".join(lines)


class MissingPhashTask(BaseTask):
    """
    Compute the perceptual hash of the images of one evidence that have none.

    For each image without a hash (NULL or empty), in the order of the ids:
    the copy in the case folder is found as the previews find it
    (``CaseDataAccess.resolve_image_path``, which keeps the path inside the
    evidence's folder of the case). An image whose copy is found and that has
    no stored ``sha256`` is counted as differing, and its copy is not read.
    The copy is read through
    one open file: its SHA-256 is computed in chunks and must equal the
    image's ``sha256`` (letter case ignored); otherwise the image is counted
    as differing and nothing is written. The perceptual hash is then
    computed with ``compute_phash`` from the same open file. It is written
    with ``set_missing_image_phash``, which changes only a row that still
    has no hash. Each hash is committed when it is written, so a
    cancel or an error keeps the hashes written before. A path that cannot
    be checked or a copy that cannot be read is counted, and the run goes on.

    The run is recorded in ``process_log`` (task ``compute_missing_phash``,
    command ``images=<total>``), finalized in every outcome: exit code 0
    when the run ended by itself, 1 after a cancel or an error; ``stdout``
    holds ``log_line``, ``stderr`` the error or ``cancelled``.

    The Images tab starts it on ``QThreadPool.globalInstance()``, the pool of
    the main window that Remove Evidence waits for. Cancel takes effect
    before the next image. The result is a ``MissingPhashResult``, also after
    a cancel; after an error the error signal is emitted instead. In every
    outcome the run writes ``log_line`` to ``processing.log`` and, when it was
    given one, to the evidence log.
    """

    LOG_SOURCE = "images"
    PROCESS_LOG_TASK = "compute_missing_phash"

    def __init__(
        self,
        case_data: "CaseDataAccess",
        evidence_id: int,
        evidence_logger: Optional["EvidenceLogger"] = None,
    ) -> None:
        super().__init__()
        self.case_data = case_data
        self.evidence_id = int(evidence_id)
        self.evidence_logger = evidence_logger

    def _find_copy(self, row: dict):
        """The path of the copy, or None if it is not there or cannot be checked."""
        try:
            path = self.case_data.resolve_image_path(
                row["rel_path"],
                evidence_id=self.evidence_id,
                discovered_by=row["first_discovered_by"],
            )
            # is_file() raises for some errors (a name too long, no access)
            return path if path is not None and path.is_file() else None
        except (OSError, ValueError):
            return None

    def run_task(self) -> MissingPhashResult:
        from core.database import create_process_log
        from core.database.helpers.images import list_images_without_phash, set_missing_image_phash
        from core.phash import compute_phash

        result = MissingPhashResult()
        manager = self.case_data.db_manager
        conn = None
        log_id = None
        try:
            label = self.case_data.get_evidence_label(self.evidence_id)
            conn = manager.get_evidence_conn(self.evidence_id, label)
            rows = list_images_without_phash(conn, self.evidence_id)
            result.total = len(rows)
            log_id = create_process_log(
                conn, self.evidence_id, self.PROCESS_LOG_TASK, f"images={result.total}"
            )
            shown = -1
            for index, row in enumerate(rows):
                if self.is_cancelled():
                    result.cancelled = True
                    break
                percent = index * 100 // result.total
                if percent != shown:
                    shown = percent
                    self.report_progress(
                        percent, f"Computing perceptual hashes: {index:,} of {_images(result.total)}"
                    )
                path = self._find_copy(row)
                if path is None:
                    result.not_found += 1
                    continue
                stored = row["sha256"]
                if not stored:
                    # Nothing to compare the copy with
                    result.differs += 1
                    continue
                # One open file: the SHA-256 in chunks, then the perceptual hash from the same file
                # (counted after the file is closed: each image in one count)
                same, phash = False, None
                try:
                    with path.open("rb") as fh:
                        digest = hashlib.sha256()
                        for chunk in iter(lambda: fh.read(1 << 20), b""):
                            digest.update(chunk)
                        same = digest.hexdigest() == str(stored).lower()
                        if same:
                            fh.seek(0)
                            # Returns None for what the picture raises
                            phash = compute_phash(fh)
                except OSError:
                    result.not_readable += 1
                    continue
                if not same:
                    result.differs += 1
                    continue
                if phash is None:
                    result.not_readable += 1
                    continue
                written = set_missing_image_phash(conn, self.evidence_id, row["id"], phash)
                conn.commit()
                if written:
                    result.computed += 1
                else:
                    result.skipped += 1
        except Exception as exc:
            result.error = str(exc) or type(exc).__name__
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            self._finalize_process_log(conn, log_id, result)
            self._write_log_line(result)
            # This thread's own connections: an uncommitted change is taken back
            manager.close_thread_connections()
        return result

    def _finalize_process_log(self, conn, log_id: Optional[int], result: MissingPhashResult) -> None:
        """Finalize the process log row; a failure is logged and does not hide the first error."""
        if conn is None or log_id is None:
            return
        from core.database import finalize_process_log

        stderr = result.error or ("cancelled" if result.cancelled else None)
        try:
            finalize_process_log(
                conn,
                log_id,
                exit_code=1 if (result.error or result.cancelled) else 0,
                stdout=result.log_line(),
                stderr=stderr,
            )
        except Exception:
            logger.warning(
                "Could not finalize process_log row %s of evidence id=%s", log_id, self.evidence_id, exc_info=True
            )

    def _write_log_line(self, result: MissingPhashResult) -> None:
        line = result.log_line()
        logger.info("Evidence id=%s: %s", self.evidence_id, line)
        if self.evidence_logger is None:
            return
        try:
            self.evidence_logger.log_message(line, "info", self.LOG_SOURCE)
        except Exception:
            logger.warning("Could not write to the log of evidence id=%s", self.evidence_id, exc_info=True)
