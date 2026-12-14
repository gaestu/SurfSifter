from __future__ import annotations

import os
import sqlite3
import threading
import traceback
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, TYPE_CHECKING

from PySide6.QtCore import QObject, QRunnable, QThread, QThreadPool, Signal, Slot

from core.evidence_fs import MountedFS, PyEwfTskFS, find_ewf_segments
from core.validation import validate_case_quick, validate_case_full
from core.logging import get_logger

if TYPE_CHECKING:
    from core.audit_logging import AuditLogger, EvidenceLogger
    from reports.generator import ExternalInvocation
from core.extraction_orchestrator import run_extraction_pipeline
from core.database import (
    create_process_log,
    finalize_process_log,
    get_download_dest_paths,
    insert_download_audit,
)
from core.database import DatabaseManager, slugify_label
from core.output_paths import OutputNames, OutputPathError
from app.services.net_download import TLS_ERROR_PREFIX, DownloadRequest, download_items, sanitize_filename
from app.config.settings import NetworkSettings
from app.data.case_data import CaseDataAccess
from extractors._shared.ingestion_frame import IngestionResult, as_ingestion_result
from extractors._shared.run_check import check_failed_reason, error_text as _error_text
from extractors._shared.run_id import new_run_id

_worker_logger = get_logger("app.services.workers")


# -----------------------------------------------------------------------------
# Validation Worker (moved from main.py )
# -----------------------------------------------------------------------------

class ValidationWorkerSignals(QObject):
    """Signals for ValidationWorker."""
    finished = Signal(object)  # ValidationReport
    error = Signal(str)  # Error message


class ValidationWorker(QRunnable):
    """Worker to run case validation in background thread."""

    def __init__(self, case_path: Path, quick: bool = True):
        super().__init__()
        self.case_path = case_path
        self.quick = quick
        self.signals = ValidationWorkerSignals()

    @Slot()
    def run(self):
        """Run validation and emit results."""
        try:
            if self.quick:
                report = validate_case_quick(self.case_path)
            else:
                report = validate_case_full(self.case_path)
            self.signals.finished.emit(report)
        except Exception as exc:
            _worker_logger.exception("Validation worker failed")
            self.signals.error.emit(str(exc))


# -----------------------------------------------------------------------------
# Task Signals and Base Classes
# -----------------------------------------------------------------------------

class TaskSignals(QObject):
    progress = Signal(int, str)
    result = Signal(object)
    error = Signal(str, str)
    finished = Signal()
    step_update = Signal(str, str, str)  # key, status, message/label


class DownloadTaskSignals(TaskSignals):
    item_progress = Signal(int, int, str)
    # Extended signal with download_id and md5 for database persistence
    # Args: item_id, ok, path, error, bytes_written, sha256, content_type, duration_s, download_id, md5
    item_finished = Signal(int, bool, str, str, int, str, str, float, int, str)


class BaseTask(QRunnable):
    """Base QRunnable that emits signals for progress, result, and errors."""

    def __init__(self) -> None:
        super().__init__()
        self.signals = TaskSignals()
        self._cancelled = False
        # Set by the pool thread as the last statement of run(), after
        # ``finished`` was emitted (issue #185): read while the GUI thread
        # waits for the pool and handles no ``finished`` signal
        self._run_ended = False

    def run_ended(self) -> bool:
        """
        True once ``run()`` has done its work and emitted ``finished`` (the
        last statement of ``run()`` sets it), also before ``finished`` is
        handled.
        """
        return self._run_ended

    def cancel(self) -> None:
        self._cancelled = True
        # If this is an ExecutorTask, also kill any active subprocess
        if hasattr(self, '_active_process') and self._active_process:
            try:
                import signal
                # Check if process is still running
                if self._active_process.poll() is None:
                    self._active_process.send_signal(signal.SIGTERM)
                    from core.logging import get_logger
                    logger = get_logger("app.workers")
                    logger.info("Sent SIGTERM to subprocess (PID: %s)", self._active_process.pid)
                else:
                    from core.logging import get_logger
                    logger = get_logger("app.workers")
                    logger.debug("Subprocess already exited (returncode: %s)", self._active_process.returncode)
            except Exception as e:
                from core.logging import get_logger
                logger = get_logger("app.workers")
                logger.error("Failed to kill subprocess: %s", e)

    def is_cancelled(self) -> bool:
        return self._cancelled

    def raise_if_cancelled(self) -> None:
        if self._cancelled:
            raise TaskCancelled()

    def report_progress(self, percent: int, message: str) -> None:
        try:
            self.signals.progress.emit(percent, message)
        except RuntimeError:
            # Signal receiver deleted (dialog closed) - silently ignore
            pass

    def report_step(self, key: str, status: str, message: str = "") -> None:
        """Emit structured step updates (key/status/message) for the GUI."""
        try:
            self.signals.step_update.emit(key, status, message)
        except RuntimeError:
            from core.logging import get_logger
            logger = get_logger("app.workers")
            logger.debug("Step signal not emitted - receiver deleted (%s:%s)", key, status)

    def run(self) -> None:  # noqa: D401
        try:
            result = self.run_task()
        except TaskCancelled:
            # finished is emitted once, in the finally block. Emitted twice,
            # the first one made a holder drop the task while the second was
            # still on its way to the GUI thread.
            pass
        except Exception as exc:  # pragma: no cover - defensive
            tb = traceback.format_exc()
            self._safe_emit_error(str(exc), tb)
        else:
            self._safe_emit_result(result)
        finally:
            self._safe_emit_finished()
            self._run_ended = True

    def _safe_emit_result(self, result: Any) -> None:
        """Safely emit result signal, ignoring if receiver deleted."""
        try:
            self.signals.result.emit(result)
        except RuntimeError:
            # Signal receiver deleted (dialog closed during cancellation)
            from core.logging import get_logger
            logger = get_logger("app.workers")
            logger.debug("Result signal not emitted - receiver deleted")

    def _safe_emit_error(self, error: str, traceback_str: str) -> None:
        """Safely emit error signal, ignoring if receiver deleted."""
        try:
            self.signals.error.emit(error, traceback_str)
        except RuntimeError:
            # Signal receiver deleted (dialog closed during cancellation)
            from core.logging import get_logger
            logger = get_logger("app.workers")
            logger.warning("Error signal not emitted - receiver deleted: %s", error)

    def _safe_emit_finished(self) -> None:
        """Safely emit finished signal, ignoring if receiver deleted."""
        try:
            self.signals.finished.emit()
        except RuntimeError:
            # Signal receiver deleted (dialog closed during cancellation)
            from core.logging import get_logger
            logger = get_logger("app.workers")
            logger.debug("Finished signal not emitted - receiver deleted")

    def run_task(self) -> Any:
        raise NotImplementedError


@dataclass(frozen=True)
class ExecutorTaskConfig:
    case_root: Path
    db_path: Path
    evidence_id: int
    mount_root: Optional[Path] = None
    ewf_paths: Optional[List[Path]] = None
    partition_index: int = -1  # -1 = auto-detect, 0 = direct FS, 1+ = specific partition
    selected_extractors: Optional[List[str]] = None  # NEW: Filter rules by extractor type
    db_manager: Optional[DatabaseManager] = None
    evidence_label: Optional[str] = None
    # bulk_extractor configuration
    bulk_extractor_scanners: Optional[List[str]] = None  # Scanner list (None/[] = all, ['email'] = URLs-only)
    bulk_extractor_threads: Optional[int] = None  # Thread count (None = auto-detect)
    bulk_extractor_existing_policy: str = "overwrite"  # "overwrite" | "reuse" | "skip"


class ExecutorTask(BaseTask):
    """Runs the full rule executor pipeline for a single evidence."""

    def __init__(self, config: ExecutorTaskConfig) -> None:
        super().__init__()
        self.config = config
        self._active_process = None  # Track subprocess for cancellation

    def run_task(self) -> None:
        self.report_progress(0, "Preparing extraction")
        self.raise_if_cancelled()

        self.report_progress(10, "Preparing evidence filesystem")
        self.raise_if_cancelled()

        # Choose filesystem backend based on configuration
        if self.config.ewf_paths:
            # Direct E01 reading via pyewf + pytsk3
            try:
                fs = PyEwfTskFS(self.config.ewf_paths, partition_index=self.config.partition_index)
            except RuntimeError as exc:
                raise RuntimeError(
                    f"Unable to open E01 image directly: {exc}\n"
                    "Please ensure pyewf and pytsk3 are installed, or mount the image manually."
                ) from exc
        elif self.config.mount_root:
            # Traditional mounted filesystem
            fs = MountedFS(self.config.mount_root)
        else:
            raise ValueError("Either ewf_paths or mount_root must be provided")

        self.report_progress(20, "Starting extraction pipeline")
        self.raise_if_cancelled()
        case_conn: Optional[sqlite3.Connection] = None
        evidence_conn: Optional[sqlite3.Connection] = None
        try:
            manager = self.config.db_manager or DatabaseManager(
                self.config.case_root,
                case_db_path=self.config.db_path,
            )
            case_conn = manager.get_case_conn()
            label = self.config.evidence_label
            if label is None:
                case_conn.row_factory = sqlite3.Row
                label_row = case_conn.execute(
                    "SELECT label FROM evidences WHERE id = ?",
                    (self.config.evidence_id,),
                ).fetchone()
                label = label_row["label"] if label_row else None
            evidence_conn = manager.get_evidence_conn(self.config.evidence_id, label)
            evidence_db_path = manager.evidence_db_path(self.config.evidence_id, label, create_dirs=False)
        except Exception as exc:
            raise RuntimeError(f"Failed to open case database: {exc}") from exc

        try:
            # Create a log callback that forwards messages to the GUI via progress signal
            def log_callback(message: str):
                # Also log to system logger
                from core.logging import get_logger
                logger = get_logger("core.extraction_orchestrator")
                logger.info(message)

                # Parse progress from bulk_extractor messages
                # Format: "bulk_extractor: fraction_read: 45.3 %"
                import re
                progress_match = re.search(r'fraction_read:\s+([\d.]+)\s*%', message)
                if progress_match:
                    # Scale 0-100% bulk_extractor progress to 20-80% overall progress
                    # (reserve 0-20% for init, 80-100% for post-processing)
                    bulk_pct = float(progress_match.group(1))
                    overall_pct = 20 + int(bulk_pct * 0.6)  # 20% + (0-100% * 60%)
                    self.report_progress(overall_pct, message)
                else:
                    # For non-progress messages, keep at base 20%
                    self.report_progress(20, message)

            # Create a process callback to track the subprocess
            def process_callback(process):
                self._active_process = process

            def step_callback(step_key: str, status: str, message: str = ""):
                self.report_step(step_key, status, message)

            summary = run_extraction_pipeline(
                fs=fs,
                case_conn=case_conn,
                evidence_conn=evidence_conn,
                evidence_id=self.config.evidence_id,
                case_root=self.config.case_root,
                selected_extractors=self.config.selected_extractors,
                bulk_extractor_scanners=self.config.bulk_extractor_scanners,  #
                bulk_extractor_threads=self.config.bulk_extractor_threads,  #
                bulk_extractor_existing_policy=self.config.bulk_extractor_existing_policy,  #
                evidence_db_path=evidence_db_path,  # For bulk_extractor output location
                log_cb=log_callback,  # Pass GUI logging callback
                process_cb=process_callback,  # Track subprocess for cancellation
                step_cb=step_callback,  # Structured step updates for GUI
            )
            return None
        finally:
            if evidence_conn is not None:
                evidence_conn.close()
            if case_conn is not None:
                case_conn.close()


# =============================================================================
# Timeline Build Task (- Phase 5)
# =============================================================================

@dataclass(frozen=True)
class TimelineBuildConfig:
    """Configuration for timeline build task."""
    case_root: Path
    db_path: Path
    evidence_id: int
    db_manager: Optional[DatabaseManager] = None


class TimelineBuildTask(BaseTask):
    """Background task to build timeline from all artifact sources.

    This task builds a unified timeline from 13 artifact sources:
    - browser_history, urls, images, os_indicators
    - cookies, bookmarks, browser_downloads, session_tabs
    - autofill, credentials, media_playback
    - hsts_entries, jump_list_entries

    It generates 19 distinct event kinds from these sources and persists
    them to the timeline table in the evidence database.
    """

    def __init__(self, config: TimelineBuildConfig) -> None:
        super().__init__()
        self.config = config

    def run_task(self) -> int:
        """Build and persist timeline. Returns event count."""
        from app.features.timeline.config import load_timeline_config
        from app.features.timeline.engine import build_timeline, persist_timeline

        self.report_progress(0, "Loading timeline configuration...")

        config = load_timeline_config()

        self.report_progress(10, "Opening evidence database...")

        # Create or get database connection via manager
        manager = self.config.db_manager or DatabaseManager(
            self.config.case_root,
            case_db_path=self.config.db_path,
        )

        case_conn: Optional[sqlite3.Connection] = None
        evidence_conn: Optional[sqlite3.Connection] = None

        try:
            # Get evidence label from case DB
            case_conn = manager.get_case_conn()
            case_conn.row_factory = sqlite3.Row
            label_row = case_conn.execute(
                "SELECT label FROM evidences WHERE id = ?",
                (self.config.evidence_id,)
            ).fetchone()
            label = label_row["label"] if label_row else None

            evidence_conn = manager.get_evidence_conn(self.config.evidence_id, label)

            self.report_progress(20, "Building timeline from artifact sources...")
            self.raise_if_cancelled()

            # Build with progress callbacks
            def progress_adapter(pct: float, msg: str) -> None:
                # Scale 0.0-1.0 to 20-80%
                scaled = 20 + int(pct * 60)
                self.report_progress(scaled, msg)
                self.raise_if_cancelled()

            events = build_timeline(
                evidence_conn,
                self.config.evidence_id,
                config,
                progress_cb=progress_adapter
            )

            self.report_progress(80, f"Persisting {len(events)} events...")
            self.raise_if_cancelled()

            # Pass evidence_id to ensure stale rows are deleted even if no events
            count = persist_timeline(evidence_conn, events, evidence_id=self.config.evidence_id)

            self.report_progress(100, f"Timeline built: {count} events")
            return count

        finally:
            if evidence_conn is not None:
                evidence_conn.close()
            if case_conn is not None:
                case_conn.close()


def start_task(task: BaseTask, pool: Optional[QThreadPool] = None) -> None:
    thread_pool = pool or QThreadPool.globalInstance()
    thread_pool.start(task)


class TaskCancelled(Exception):
    """Raised when a task is cancelled cooperatively."""


class _IngestionOutcome(tuple):
    """
    What ``_run_single_ingestion`` returns: the pair ``(success, message)``
    (True kept, False failed or cancelled, None skipped), and in ``result``
    the ``IngestionResult`` it was read from (None without one).
    """

    result: Optional[IngestionResult]

    def __new__(cls, success: Optional[bool], message: str, result: Optional[IngestionResult] = None):
        outcome = super().__new__(cls, (success, message))
        outcome.result = result
        return outcome


# Said of a cancelled run whose manifest could not be made to say
# ``cancelled`` (#177)
_OUTPUT_UNMARKED_TEXT = (
    "its output could not be marked as cancelled and may be reused or ingested "
    "by a later run as if it were complete"
)


class _ExtractionOutcome(tuple):
    """
    What ``_run_single_extraction`` returns: the pair ``(success, message)``
    (True succeeded, False failed or cancelled, None skipped), in
    ``cancelled`` whether Cancel reached the run while it ran or before the
    extractor was started (#177), and in ``output_unmarked`` whether the
    manifest of a cancelled run could not be made to say ``cancelled``.
    """

    cancelled: bool
    output_unmarked: bool

    def __new__(
        cls, success: Optional[bool], message: str, cancelled: bool = False,
        output_unmarked: bool = False,
    ):
        outcome = super().__new__(cls, (success, message))
        outcome.cancelled = cancelled
        outcome.output_unmarked = output_unmarked
        return outcome


@dataclass
class DownloadTaskConfig:
    case_root: Path
    case_db_path: Path
    evidence_id: int
    items: List[Dict[str, Any]]  # each requires url, filename, domain
    network: NetworkSettings
    db_manager: Optional[DatabaseManager] = None
    evidence_label: Optional[str] = None  # Required for evidence DB connection
    caller_info: str = "download_tab"
    # False: the run does not verify TLS certificates ("Do not verify TLS
    # certificates" in the Download dialog); every audit row says so
    verify_tls: bool = True


class DownloadTask(BaseTask):
    def __init__(self, config: DownloadTaskConfig) -> None:
        super().__init__()
        self.signals = DownloadTaskSignals()
        self.config = config

    @staticmethod
    def _map_download_outcome(error: Optional[str], ok: bool, status_code: Optional[int]) -> tuple[str, bool, Optional[str]]:
        """
        Map net_download result fields to canonical audit outcome.

        Returns:
            (outcome, blocked, reason)
        """
        if ok:
            return ("success", False, None)

        reason = (error or "").strip() or None
        lower_reason = (reason or "").lower()

        if lower_reason == "cancelled" or lower_reason.startswith("cancelled;"):
            return ("cancelled", False, reason)

        if lower_reason.startswith("blocked content-type"):
            return ("blocked", True, reason)

        if lower_reason.startswith(TLS_ERROR_PREFIX.lower()):
            return ("error", False, reason)

        if status_code is not None:
            return ("failed", False, reason or f"HTTP {status_code}")

        if lower_reason.startswith("http ") or lower_reason.startswith("size limit exceeded"):
            return ("failed", False, reason)

        return ("error", False, reason or "unknown error")

    def _reserve_recorded_paths(
        self, conn: sqlite3.Connection, output_names: OutputNames, base_dir: Path
    ) -> None:
        """
        Reserve the paths that rows of earlier downloads record, also where
        the file is gone: a row keeps pointing at the content it recorded.

        A row stores its path relative to the case folder (absolute where it
        did not lie below it), with the separator of the system that wrote
        it. A path outside the downloads folder, or one that cannot be
        reserved, is left out.
        """
        for recorded in get_download_dest_paths(conn, self.config.evidence_id):
            # A case written on Windows has "\\" between the parts
            path = Path(recorded.replace("\\", "/"))
            if not path.is_absolute():
                path = self.config.case_root / path
            try:
                output_names.claim(path.relative_to(base_dir).as_posix(), recorded)
            except (ValueError, OutputPathError):
                continue

    def run_task(self) -> Dict[str, Any]:
        manager = self.config.db_manager or DatabaseManager(
            self.config.case_root,
            case_db_path=self.config.case_db_path,
        )
        # Retrieve evidence label if not provided
        label = self.config.evidence_label
        if label is None:
            case_conn = manager.get_case_conn()
            case_conn.row_factory = sqlite3.Row
            label_row = case_conn.execute(
                "SELECT label FROM evidences WHERE id = ?",
                (self.config.evidence_id,),
            ).fetchone()
            label = label_row["label"] if label_row else None
            case_conn.close()
        conn = manager.get_evidence_conn(self.config.evidence_id, label)
        log_id = create_process_log(
            conn,
            self.config.evidence_id,
            "download",
            f"items={len(self.config.items)}",
        )
        try:
            # Compute evidence slug for correct folder path
            evidence_slug = slugify_label(label, self.config.evidence_id)
            base_dir = (
                self.config.case_root
                / "evidences"
                / evidence_slug
                / "_downloads"
            )
            requests_list: List[DownloadRequest] = []
            # Map item_id to download_id for database updates
            download_id_map: Dict[int, int] = {}
            # Host and file name come from the URL. Every download gets its
            # own file below the downloads folder: two URLs with the same
            # host and file name do not share one, a name that a file in the
            # folder (on_disk) or a row of an earlier download has is not
            # given again, and no host gets the folder of the thumbnails.
            output_names = OutputNames(base_dir, own_names=["thumbnails"])
            self._reserve_recorded_paths(conn, output_names, base_dir)

            for idx, item in enumerate(self.config.items, start=1):
                domain = item.get("domain") or "misc"
                domain_safe = sanitize_filename(domain)
                filename = sanitize_filename(item.get("filename") or f"download-{idx}")
                try:
                    dest = output_names.unique(f"{domain_safe}/{filename}", item["url"], on_disk=True)
                except OutputPathError as exc:
                    # No file can be written for this URL (its folder leads
                    # out of the downloads folder): it is reported as
                    # failed, the other downloads go on
                    _worker_logger.warning("Download of %s not started: %s", item["url"], exc)
                    self.signals.item_finished.emit(
                        idx, False, "", f"Not started: {exc}", 0, "", "", 0.0,
                        int(item.get("download_id") or 0), "",
                    )
                    continue
                requests_list.append(
                    DownloadRequest(
                        item_id=idx,
                        url=item["url"],
                        dest_path=dest,
                        domain=domain_safe,
                    )
                )
                # Store download_id if provided (for database wiring)
                if item.get("download_id"):
                    download_id_map[idx] = item["download_id"]

            def progress_cb(item_id: int, pct: int, note: str) -> None:
                self.signals.item_progress.emit(item_id, pct, note)
                self.report_progress(pct, note)

            results = download_items(
                requests_list,
                concurrency=self.config.network.concurrency,
                timeout_s=self.config.network.timeout_s,
                retries=self.config.network.retries,
                max_bytes=self.config.network.max_bytes,
                allowed_content_types=self.config.network.allowed_content_types,
                progress_cb=progress_cb,
                should_cancel=self.is_cancelled,
                verify_tls=self.config.verify_tls,
            )
            ok = sum(1 for res in results if res.ok)
            for res in results:
                # Include download_id and md5 in signal
                download_id = download_id_map.get(res.item_id, 0)
                self.signals.item_finished.emit(
                    res.item_id,
                    res.ok,
                    str(res.dest_path) if res.dest_path else "",
                    (res.error or ""),
                    res.bytes_written,
                    res.sha256 or "",
                    res.content_type or "",
                    float(res.duration_s),
                    download_id,
                    res.md5 or "",
                )
                outcome, blocked, reason = self._map_download_outcome(
                    res.error,
                    res.ok,
                    res.status_code,
                )
                insert_download_audit(
                    conn,
                    self.config.evidence_id,
                    res.url,
                    "GET",
                    outcome,
                    blocked=blocked,
                    reason=reason,
                    status_code=res.status_code,
                    attempts=res.attempts,
                    duration_s=res.duration_s,
                    bytes_written=res.bytes_written,
                    content_type=res.content_type,
                    caller_info=self.config.caller_info,
                    # What the run was set to, also for a download that
                    # failed before a connection was made
                    tls_verified=self.config.verify_tls,
                )
            conn.commit()
            log_lines = []
            tls_display = "verified" if self.config.verify_tls else "unverified"
            for res in results:
                dest_display = str(res.dest_path) if res.dest_path else "-"
                status_display = res.status_code if res.status_code is not None else "NA"
                line = (
                    f"id={res.item_id} url={res.url} status={status_display} "
                    f"bytes={res.bytes_written} sha={res.sha256 or '-'} md5={res.md5 or '-'} "
                    f"ctype={res.content_type or '-'} dur={res.duration_s:.2f}s dest={dest_display} "
                    f"tls={tls_display}"
                )
                if res.error:
                    line += f" error={res.error}"
                log_lines.append(line)
            summary = f"ok={ok} failed={len(results) - ok}"
            stdout = summary if not log_lines else summary + "\n" + "\n".join(log_lines)
            finalize_process_log(
                conn,
                log_id,
                exit_code=0,
                stdout=stdout,
                stderr="",
            )
            return {
                "results": [
                    {
                        **res.__dict__,
                        "dest_path": str(res.dest_path) if res.dest_path else "",
                    }
                    for res in results
                ]
            }
        finally:
            conn.close()


# --- Case Loading Task (Phase 2: Background Loading) ---


@dataclass(frozen=True)
class CaseLoadTaskConfig:
    """Configuration for background case loading."""
    case_path: Path
    db_path: Optional[Path] = None  # Auto-detected if None


@dataclass
class CaseLoadResult:
    """Result of background case loading."""
    case_path: Path
    db_path: Path
    db_manager: DatabaseManager
    case_metadata: Dict[str, Any]
    evidences: List[Dict[str, Any]]
    error: Optional[str] = None


class CaseLoadTask(BaseTask):
    """
    Background task for loading case data without blocking the UI.

    Phase 2 implementation: Loads case database, metadata, and evidence list
    in a background thread while showing a progress dialog.
    """

    def __init__(self, config: CaseLoadTaskConfig) -> None:
        super().__init__()
        self.config = config

    def run_task(self) -> CaseLoadResult:
        from core.database import DatabaseManager, find_case_database

        case_path = self.config.case_path
        db_path = self.config.db_path

        # Step 1: Find case database
        self.report_progress(10, "Locating case database...")
        self.raise_if_cancelled()

        if db_path is None:
            db_path = find_case_database(case_path)
            if db_path is None:
                return CaseLoadResult(
                    case_path=case_path,
                    db_path=Path(),
                    db_manager=None,
                    case_metadata={},
                    evidences=[],
                    error=f"No case database found in: {case_path}"
                )

        db_path = db_path.resolve()

        # Step 2: Initialize database manager
        self.report_progress(30, "Opening database...")
        self.raise_if_cancelled()

        try:
            db_manager = DatabaseManager(case_path, case_db_path=db_path)
        except Exception as exc:
            return CaseLoadResult(
                case_path=case_path,
                db_path=db_path,
                db_manager=None,
                case_metadata={},
                evidences=[],
                error=f"Failed to open case database: {exc}"
            )

        # Step 3: Load case metadata
        self.report_progress(50, "Loading case metadata...")
        self.raise_if_cancelled()

        try:
            case_data = CaseDataAccess(case_path, db_manager=db_manager)
            case_metadata = case_data.get_case_metadata()
        except Exception as exc:
            return CaseLoadResult(
                case_path=case_path,
                db_path=db_path,
                db_manager=db_manager,
                case_metadata={},
                evidences=[],
                error=f"Failed to load case metadata: {exc}"
            )

        # Step 4: List evidences (metadata only, no artifact loading)
        self.report_progress(70, "Loading evidence list...")
        self.raise_if_cancelled()

        try:
            evidences = case_data.list_evidences()
        except Exception as exc:
            return CaseLoadResult(
                case_path=case_path,
                db_path=db_path,
                db_manager=db_manager,
                case_metadata=case_metadata,
                evidences=[],
                error=f"Failed to list evidences: {exc}"
            )

        # Step 5: Ensure case record exists
        self.report_progress(90, "Finalizing...")
        self.raise_if_cancelled()

        # Check/create case record if needed
        conn = db_manager.get_case_conn()
        try:
            row = conn.execute("SELECT id FROM cases LIMIT 1").fetchone()
            if not row:
                import time
                folder_name = case_path.name
                case_number = folder_name
                case_name = folder_name
                if folder_name.endswith("_browser_analyzing"):
                    case_number = folder_name[:-len("_browser_analyzing")]
                    case_name = case_number
                utc_now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                conn.execute(
                    """
                    INSERT INTO cases(case_id, title, created_at_utc, case_number, case_name)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (case_number, case_name, utc_now, case_number, case_name),
                )
                conn.commit()
                # Reload metadata after insert
                case_metadata = case_data.get_case_metadata()
        finally:
            pass  # Connection managed by DatabaseManager

        self.report_progress(100, "Case loaded successfully")

        return CaseLoadResult(
            case_path=case_path,
            db_path=db_path,
            db_manager=db_manager,
            case_metadata=case_metadata,
            evidences=evidences,
            error=None
        )


# --- Download Post-Processing Task ---


class DownloadPostProcessSignals(TaskSignals):
    """Signals for download post-processing task."""
    # item_id, download_id, success, phash (or empty), error
    item_processed = Signal(int, int, bool, str, str)


@dataclass(frozen=True)
class DownloadPostProcessConfig:
    """Configuration for download post-processing."""
    case_root: Path
    case_db_path: Path
    evidence_id: int
    # List of (item_id, download_id, file_path) tuples to process
    items: List[Tuple[int, int, Path]]
    db_manager: Optional[DatabaseManager] = None
    evidence_label: Optional[str] = None  # For computing thumbnail path


class DownloadPostProcessTask(BaseTask):
    """
    Post-process downloaded images: compute pHash, extract EXIF, get dimensions.

    Runs after successful image downloads to populate image metadata fields.
    """

    def __init__(self, config: DownloadPostProcessConfig) -> None:
        super().__init__()
        self.signals = DownloadPostProcessSignals()
        self.config = config

    def run_task(self) -> Dict[str, Any]:
        import json
        from PIL import Image, UnidentifiedImageError
        from core.image_codecs import ensure_pillow_heif_registered
        from core.phash import compute_phash
        from extractors._shared.carving.exif import extract_exif
        from app.services.thumbnailer import ensure_thumbnail

        manager = self.config.db_manager or DatabaseManager(
            self.config.case_root,
            case_db_path=self.config.case_db_path,
        )

        case_data = CaseDataAccess(
            self.config.case_root,
            self.config.case_db_path,
            db_manager=manager,
        )

        # Compute evidence slug for thumbnail path
        evidence_label = self.config.evidence_label
        if evidence_label is None:
            case_conn = manager.get_case_conn()
            case_conn.row_factory = sqlite3.Row
            label_row = case_conn.execute(
                "SELECT label FROM evidences WHERE id = ?",
                (self.config.evidence_id,),
            ).fetchone()
            evidence_label = label_row["label"] if label_row else None
            case_conn.close()

        evidence_slug = slugify_label(evidence_label, self.config.evidence_id) if evidence_label else f"evidence_{self.config.evidence_id}"

        processed = 0
        failed = 0
        total = len(self.config.items)

        for idx, (item_id, download_id, file_path) in enumerate(self.config.items):
            self.raise_if_cancelled()

            pct = int((idx / total) * 100) if total > 0 else 0
            self.report_progress(pct, f"Processing image {idx + 1}/{total}")

            if not file_path.exists():
                failed += 1
                self.signals.item_processed.emit(item_id, download_id, False, "", "File not found")
                continue

            try:
                # Compute perceptual hash
                phash = compute_phash(file_path)

                # Extract EXIF metadata
                exif_data = extract_exif(file_path)
                exif_json = json.dumps(exif_data, sort_keys=True) if exif_data else "{}"

                # Get image dimensions
                width: Optional[int] = None
                height: Optional[int] = None
                try:
                    ensure_pillow_heif_registered()
                    with Image.open(file_path) as img:
                        width, height = img.size
                except (UnidentifiedImageError, OSError):
                    pass

                # Generate thumbnail (inside _downloads/thumbnails/ folder)
                thumb_dir = self.config.case_root / "evidences" / evidence_slug / "_downloads" / "thumbnails"
                try:
                    ensure_thumbnail(file_path, thumb_dir)
                except Exception:
                    pass  # Non-critical

                # Update database
                case_data.update_download_image_metadata(
                    self.config.evidence_id,
                    download_id,
                    phash=phash,
                    exif_json=exif_json,
                    width=width,
                    height=height,
                )

                processed += 1
                self.signals.item_processed.emit(
                    item_id, download_id, True, phash or "", ""
                )

            except Exception as exc:
                failed += 1
                from core.logging import get_logger
                logger = get_logger("app.workers")
                logger.warning("Failed to post-process image %s: %s", file_path, exc)
                self.signals.item_processed.emit(
                    item_id, download_id, False, "", str(exc)
                )

        self.report_progress(100, f"Processed {processed} images, {failed} failed")

        return {
            "processed": processed,
            "failed": failed,
            "total": total,
        }


# -----------------------------------------------------------------------------
# Batch Hash List Import Task
# -----------------------------------------------------------------------------


class BatchHashListImportSignals(TaskSignals):
    """Signals for batch hash list import progress."""
    # current_index, total_count, current_filename
    file_progress = Signal(int, int, str)


@dataclass(frozen=True)
class BatchHashListImportConfig:
    """Configuration for batch hash list import."""
    files: Tuple[Path, ...]  # Use tuple for frozen dataclass
    conflict_policy: str  # "skip", "overwrite", "rename"


class BatchHashListImportTask(BaseTask):
    """Background task for batch hash list import."""

    def __init__(self, config: BatchHashListImportConfig) -> None:
        super().__init__()
        self.config = config
        self.signals = BatchHashListImportSignals()
        self._results: List[Any] = []  # Will hold ImportResult objects

    def get_results(self) -> List[Any]:
        """Get import results after task completes."""
        return self._results

    def run_task(self) -> Dict[str, Any]:
        from core.matching import ReferenceListManager, ConflictPolicy

        ref_manager = ReferenceListManager()

        # Map string to enum
        policy_map = {
            "skip": ConflictPolicy.SKIP,
            "overwrite": ConflictPolicy.OVERWRITE,
            "rename": ConflictPolicy.RENAME,
        }
        conflict_policy = policy_map.get(self.config.conflict_policy, ConflictPolicy.SKIP)

        def progress_cb(current: int, total: int, filename: str) -> None:
            self.report_progress(
                int(100 * current / total) if total > 0 else 0,
                f"Importing {filename}..."
            )
            # Also emit file-level progress
            try:
                self.signals.file_progress.emit(current, total, filename)
            except RuntimeError:
                pass  # Signal receiver deleted

        def cancel_cb() -> bool:
            return self._cancelled

        # Run batch import
        self._results = ref_manager.import_hashlist_batch(
            files=list(self.config.files),
            conflict_policy=conflict_policy,
            progress_callback=progress_cb,
            cancel_check=cancel_cb,
        )

        # Calculate summary
        imported = sum(1 for r in self._results if r.status in ("imported", "overwritten", "renamed"))
        skipped = sum(1 for r in self._results if r.status == "skipped")
        errors = sum(1 for r in self._results if r.status == "error")
        cancelled = sum(1 for r in self._results if r.status == "cancelled")

        self.report_progress(100, "Complete")

        return {
            "imported": imported,
            "skipped": skipped,
            "errors": errors,
            "cancelled": cancelled,
            "total": len(self.config.files),
            "results": self._results,
        }


# -----------------------------------------------------------------------------
# Batch URL List Import Task
# -----------------------------------------------------------------------------


class BatchUrlListImportSignals(TaskSignals):
    """Signals for batch URL list import progress."""
    # current_index, total_count, current_filename
    file_progress = Signal(int, int, str)


@dataclass(frozen=True)
class BatchUrlListImportConfig:
    """Configuration for batch URL list import."""
    files: Tuple[Path, ...]
    conflict_policy: str
    category: str
    description: str
    is_regex: bool = False


class BatchUrlListImportTask(BaseTask):
    """Background task for batch URL list import."""

    def __init__(self, config: BatchUrlListImportConfig) -> None:
        super().__init__()
        self.config = config
        self.signals = BatchUrlListImportSignals()
        self._results: List[Any] = []

    def get_results(self) -> List[Any]:
        """Get import results after task completes."""
        return self._results

    def run_task(self) -> Dict[str, Any]:
        from core.matching import ReferenceListManager, ConflictPolicy

        ref_manager = ReferenceListManager()

        policy_map = {
            "skip": ConflictPolicy.SKIP,
            "overwrite": ConflictPolicy.OVERWRITE,
            "rename": ConflictPolicy.RENAME,
        }
        conflict_policy = policy_map.get(self.config.conflict_policy, ConflictPolicy.SKIP)

        def progress_cb(current: int, total: int, filename: str) -> None:
            self.report_progress(
                int(100 * current / total) if total > 0 else 0,
                f"Importing {filename}..."
            )
            try:
                self.signals.file_progress.emit(current, total, filename)
            except RuntimeError:
                pass

        def cancel_cb() -> bool:
            return self._cancelled

        self._results = ref_manager.import_urllist_batch(
            files=list(self.config.files),
            conflict_policy=conflict_policy,
            category=self.config.category,
            description=self.config.description,
            is_regex=self.config.is_regex,
            progress_callback=progress_cb,
            cancel_check=cancel_cb,
        )

        imported = sum(1 for r in self._results if r.status == "imported")
        overwritten = sum(1 for r in self._results if r.status == "overwritten")
        renamed = sum(1 for r in self._results if r.status == "renamed")
        skipped = sum(1 for r in self._results if r.status == "skipped")
        errors = sum(1 for r in self._results if r.status == "error")
        cancelled = sum(1 for r in self._results if r.status == "cancelled")

        self.report_progress(100, "Complete")

        return {
            "imported": imported,
            "overwritten": overwritten,
            "renamed": renamed,
            "skipped": skipped,
            "errors": errors,
            "cancelled": cancelled,
            "total": len(self.config.files),
            "results": self._results,
        }


# =============================================================================
# Extract & Ingest Worker (moved from features/extraction/workers.py )
# =============================================================================


class ExtractAndIngestWorker(QThread):
    """
    Background worker for combined extraction and ingestion.

    Runs extraction followed by immediate ingestion for multiple extractors,
    emitting progress signals for both phases.

    Signals:
        extractor_started(int, str, str): index, display_name, phase ("extract"/"ingest")
        extractor_finished(int, str, str, bool, str): index, display_name, phase, success, message
        batch_finished(list, list, list, list, bool, list): succeeded, partial,
            skipped, failed, cancelled, cancelled_extractors. ``partial``
            holds the display names of extractors whose run ended
            ``partial`` (status of the last run's manifest); they are not in
            ``succeeded`` (issue #107). ``cancelled_extractors`` holds
            (display name, reason) of each extractor whose extraction or
            ingestion was cancelled while it ran, or whose extraction was
            cancelled before it started; they are in no other list (issue
            #177).
        log_message(str): message for logging
        run_error(str): ``run()`` ended on an error that nothing else
            caught; ``batch_finished`` is not emitted then (issue #220).

    ``cancel()`` reaches the extraction or ingestion that is running through
    its callbacks, and no extractor starts after it (issue #177).

    An exception in one extractor's check or phase counts that extractor as
    failed, and the batch goes on with the next one (issue #220).

    Moved to services/workers.py to fix dependency direction violation.
    """

    extractor_started = Signal(int, str, str)  # index, display_name, phase
    extractor_finished = Signal(int, str, str, bool, str)  # index, display_name, phase, success, message
    # succeeded, partial, skipped, failed, cancelled, cancelled_extractors
    batch_finished = Signal(list, list, list, list, bool, list)
    log_message = Signal(str)  # log message
    run_error = Signal(str)  # the error run() ended on; no batch_finished

    def __init__(
        self,
        extractors: list,
        evidence_fs,
        evidence_source_path,
        evidence_id: int,
        evidence_label: str,
        workspace_dir: Path,
        db_manager,
        overwrite_mode: str = 'overwrite',
        evidence_logger: Optional["EvidenceLogger"] = None,
        parent=None,
        batch_id: Optional[str] = None,
    ):
        super().__init__(parent)
        # The id of the batch (#168), in the command of every process_log
        # row the batch writes; the case-wide run passes its own, so the
        # rows of all evidences name it. Every extractor run of the batch
        # has a run id of its own.
        self.batch_id = batch_id
        # The run id of each extraction of the batch, by extractor name: an
        # ingestion of output without a run id in its manifest takes it
        self._extraction_run_ids: Dict[str, str] = {}
        self.extractors = extractors
        self.evidence_fs = evidence_fs
        self.evidence_source_path = evidence_source_path
        self.evidence_id = evidence_id
        self.evidence_label = evidence_label
        self.workspace_dir = workspace_dir
        self.db_manager = db_manager
        self.overwrite_mode = overwrite_mode
        self.evidence_logger = evidence_logger
        self._cancelled = False
        # The callbacks of the extraction or ingestion that is running.
        # cancel() is called in the GUI thread while run() sets them: the
        # lock makes a cancel reach either them or the next ones (#177).
        self._cancel_lock = threading.Lock()
        self._current_callbacks = None

    def cancel(self):
        """
        Request cancellation.

        The extraction or ingestion that is running is told through its
        callbacks (``is_cancelled()``); no further extractor is started.
        """
        with self._cancel_lock:
            self._cancelled = True
            if self._current_callbacks is not None:
                self._current_callbacks.cancel()

    def _track_callbacks(self, callbacks) -> None:
        """
        Make ``callbacks`` the ones that ``cancel()`` reaches (None: none).

        A cancel that came before is passed on to them at once.
        """
        with self._cancel_lock:
            self._current_callbacks = callbacks
            if callbacks is not None and self._cancelled:
                callbacks.cancel()

    def run(self):
        """
        Run the batch (``_run_batch``).

        An error that nothing else caught ends the batch without
        ``batch_finished``: it goes to processing.log with the traceback, to
        the run log and the evidence log, and ``run_error`` reports it, so
        that the dialog of the run is closed (issue #220).
        """
        try:
            self._run_batch()
        except Exception as exc:
            text = _error_text(exc)
            _worker_logger.exception("Extract & Ingest of %s ended on an error", self.evidence_label)
            message = f"Extract & Ingest ended on an error: {text}"
            self._log_to_evidence("general", message, "error")
            self.log_message.emit(f"❌ {message}")
            self.run_error.emit(text)

    def _phase_raised(self, meta, phase: str, exc: Exception, reason: Optional[str] = None) -> str:
        """
        Record an exception of one extractor's check or phase (issue #220).

        The traceback goes to processing.log and the reason to the evidence
        log; the caller counts the extractor as failed, and the run log gets
        the reason through that. Returns the reason (``reason``, else the
        type and the text of the error). Called inside the ``except``.
        """
        what = phase if reason is None else f"{phase} check"
        if reason is None:
            reason = _error_text(exc)
        _worker_logger.error("The %s of %s raised an error", what, meta.name, exc_info=True)
        self._log_to_evidence(meta.name, f"{phase.capitalize()} failed: {reason}", "error")
        return reason

    def _run_batch(self):
        """Run extraction + ingestion in two phases: extract all, then ingest successes."""
        import inspect
        import json
        import shutil
        import time
        from extractors.workers import WorkerCallbacks

        succeeded = []
        partial = []
        skipped = []
        failed = []
        # (display name, reason) of the extractors cancelled while they ran
        # or before they started
        cancelled_extractors = []
        evidence_slug = slugify_label(self.evidence_label, self.evidence_id)

        def emit_finished() -> None:
            self.batch_finished.emit(
                succeeded, partial, skipped, failed,
                self._cancelled or bool(cancelled_extractors), cancelled_extractors,
            )

        def finish_ok(display_name: str, ended_partial: bool, done_message: str) -> None:
            """Put an extractor whose phases succeeded into succeeded or partial."""
            if ended_partial:
                partial.append(display_name)
                self.log_message.emit(
                    f"⚠️ Completed {display_name} with status 'partial' "
                    "(not everything found was extracted)"
                )
            else:
                succeeded.append(display_name)
                self.log_message.emit(done_message)

        # The id of this batch; each extractor run gets its own run id (#168)
        if not self.batch_id:
            self.batch_id = new_run_id()
        batch_id = self.batch_id
        self.log_message.emit(f"🔄 Extract & Ingest batch started (batch id: {batch_id})")

        # === PHASE 1: EXTRACTION ===
        extraction_results = []  # List of (extractor, success, message, ended_partial)

        for i, extractor in enumerate(self.extractors):
            if self._cancelled:
                self.log_message.emit("❌ Extract & Ingest cancelled during extraction phase")
                emit_finished()
                return

            meta = extractor.metadata
            self.log_message.emit(f"🔄 Extracting {meta.display_name} ({i+1}/{len(self.extractors)})")

            self.extractor_started.emit(i, meta.name, "extract")
            try:
                outcome = self._run_single_extraction(extractor, evidence_slug, batch_id)
            except Exception as exc:
                # Counted as failed; the batch goes on (#220)
                outcome = _ExtractionOutcome(False, self._phase_raised(meta, "extraction", exc))
            finally:
                self._track_callbacks(None)
            extract_success, extract_msg = outcome

            if outcome.cancelled:
                # Stopped by Cancel, or not started: not failed; its
                # process_log row says cancelled, and so does the manifest of
                # a run that had started, unless it could not be marked (#177)
                reason = "Extraction cancelled"
                if outcome.output_unmarked:
                    reason += f"; {_OUTPUT_UNMARKED_TEXT}"
                cancelled_extractors.append((meta.display_name, reason))
                self.log_message.emit(f"❌ Extraction cancelled for {meta.display_name} - {extract_msg}")
                self.extractor_finished.emit(i, meta.name, "extract", False, extract_msg)
                extraction_results.append((extractor, False, extract_msg, False))
            elif extract_success is None:
                # Extraction skipped
                skipped.append((meta.display_name, f"Extraction: {extract_msg}"))
                self.log_message.emit(f"⚠️ Skipped {meta.display_name} - {extract_msg}")
                self.extractor_finished.emit(i, meta.name, "extract", False, extract_msg)
                extraction_results.append((extractor, None, extract_msg, False))
            elif not extract_success:
                # Extraction failed
                failed.append((meta.display_name, f"Extraction failed: {extract_msg}"))
                self.log_message.emit(f"❌ Extraction failed for {meta.display_name} - {extract_msg}")
                self.extractor_finished.emit(i, meta.name, "extract", False, extract_msg)
                extraction_results.append((extractor, False, extract_msg, False))
            else:
                # Extraction succeeded; a partial run is reported as partial
                # at the end of the batch (#107)
                ended_partial = self._last_run_ended_partial(extractor, evidence_slug)
                if ended_partial:
                    self.log_message.emit(
                        f"⚠️ Extraction completed for {meta.display_name} with status 'partial'"
                    )
                else:
                    self.log_message.emit(f"✅ Extraction completed for {meta.display_name}")
                self.extractor_finished.emit(i, meta.name, "extract", True, "")
                extraction_results.append((extractor, True, "", ended_partial))

        # Check cancellation before ingestion phase
        if self._cancelled:
            self.log_message.emit("❌ Extract & Ingest cancelled after extraction phase")
            emit_finished()
            return

        # === PHASE 2: INGESTION ===
        self.log_message.emit(f"📥 Starting ingestion phase (batch id: {batch_id})")

        ingest_index = 0
        for i, (extractor, extract_success, extract_msg, ended_partial) in enumerate(extraction_results):
            if self._cancelled:
                self.log_message.emit("❌ Extract & Ingest cancelled during ingestion phase")
                break

            meta = extractor.metadata

            # Skip if extraction didn't succeed
            if extract_success is not True:
                continue

            # Skip if extractor can't ingest
            if not meta.can_ingest:
                finish_ok(meta.display_name, ended_partial, f"✅ Completed {meta.display_name} (no ingestion)")
                continue

            # Run ingestion
            self.log_message.emit(f"📥 Ingesting {meta.display_name} ({ingest_index+1}/{len([e for e, s, _, _ in extraction_results if s is True and e.metadata.can_ingest])})")
            self.extractor_started.emit(i, meta.name, "ingest")

            try:
                outcome = self._run_single_ingestion(extractor, evidence_slug, batch_id)
            except Exception as exc:
                # Counted as failed; the batch goes on (#220)
                outcome = _IngestionOutcome(False, self._phase_raised(meta, "ingestion", exc))
            finally:
                self._track_callbacks(None)
            ingest_success, ingest_msg = outcome
            ingest_status = getattr(getattr(outcome, "result", None), "status", None)

            if ingest_success is None:
                # Ingestion skipped (but extraction succeeded)
                # Check if this is a "data already exists" skip (count as success) vs a real skip
                if "already in database" in ingest_msg.lower() or "already exists" in ingest_msg.lower():
                    # Extractor wrote directly to DB during extraction - count as success
                    finish_ok(
                        meta.display_name, ended_partial,
                        f"✅ Completed {meta.display_name} (data written during extraction)",
                    )
                    self.extractor_finished.emit(i, meta.name, "ingest", True, "")
                else:
                    skipped.append((meta.display_name, f"Ingestion: {ingest_msg}"))
                    self.log_message.emit(f"⚠️ Ingestion skipped for {meta.display_name} - {ingest_msg}")
                    self.extractor_finished.emit(i, meta.name, "ingest", False, ingest_msg)
            elif ingest_status == "cancelled":
                # Rolled back: the database holds what it held before. The
                # batch ends as cancelled; the extractor is listed as cancelled.
                cancelled_extractors.append(
                    (meta.display_name, "Ingestion cancelled; the database was not changed")
                )
                self.log_message.emit(
                    f"❌ Ingestion cancelled for {meta.display_name} - the database was not changed, "
                    "the rows of an earlier ingestion stay"
                )
                self.extractor_finished.emit(i, meta.name, "ingest", False, ingest_msg)
            elif not ingest_success:
                # Ingestion failed
                failed.append((meta.display_name, f"Ingestion failed: {ingest_msg}"))
                self.log_message.emit(f"❌ Ingestion failed for {meta.display_name} - {ingest_msg}")
                self.extractor_finished.emit(i, meta.name, "ingest", False, ingest_msg)
            elif ingest_status == "partial":
                # Kept what could be read; the log names what is missing
                partial.append(meta.display_name)
                self.log_message.emit(
                    f"⚠️ Completed {meta.display_name} with status 'partial' "
                    f"(not everything was ingested: {outcome.result.short_reason()})"
                )
                self._log_ingestion_changes(outcome)
                self.extractor_finished.emit(i, meta.name, "ingest", True, "")
            else:
                # Both phases succeeded
                finish_ok(meta.display_name, ended_partial, f"✅ Completed {meta.display_name}")
                self._log_ingestion_changes(outcome)
                self.extractor_finished.emit(i, meta.name, "ingest", True, "")

            ingest_index += 1

        emit_finished()

    def _last_run_ended_partial(self, extractor, evidence_slug: str) -> bool:
        """
        Whether the manifest of the extractor's last run says ``partial``.

        Read after a successful extraction, also of reused output (which keeps
        the outcome of the run that wrote it, as the statistics do, #102).
        Finds the manifest of extractors with one folder per run too.
        """
        from extractors._shared.output_reuse import last_run_status

        try:
            output_dir = extractor.get_output_dir(self.workspace_dir, evidence_slug)
            return last_run_status(output_dir) == "partial"
        except Exception as exc:
            _worker_logger.warning(
                "Could not read the run status of %s: %s", extractor.metadata.name, exc
            )
            # In the run log too: the summary then lists the run as succeeded
            self.log_message.emit(
                f"⚠️ Could not read the run status of {extractor.metadata.display_name}: "
                "a partial run is not shown as partial in the summary"
            )
            return False

    def _make_callbacks(self, extractor_name: str):
        """
        Callbacks for the extraction and for the ingestion of an extractor.

        Both phases build them here, so that they are wired alike (#154):
        ``WorkerCallbacks`` writes a message (``on_log``) and an error
        (``on_error``) to the evidence log, and the signals bring them to the
        log box of the run, each once.
        """
        from extractors.workers import WorkerCallbacks

        callbacks = WorkerCallbacks(
            evidence_logger=self.evidence_logger,
            extractor_name=extractor_name
        )
        callbacks.log_message.connect(
            lambda msg, level: self.log_message.emit(f"[{extractor_name}] {msg}")
        )
        # Also connect error signal to make errors visible in batch runs
        callbacks.error.connect(
            lambda err, details: self.log_message.emit(
                f"[{extractor_name}] ❌ {err}: {details}" if details else f"[{extractor_name}] ❌ {err}"
            )
        )
        return callbacks

    def _run_single_extraction(self, extractor, evidence_slug: str, batch_id: str) -> tuple:
        """
        Run extraction phase for a single extractor.

        The run gets a run id of its own (#168), passed in
        ``config["run_id"]``; reused output keeps the run id of its
        manifest. The process_log row names the batch in its command. A run
        that the check refuses, or whose check fails, gets a row too.

        Returns:
            An ``_ExtractionOutcome``:
            (True, "") - Success
            (False, error_message) - Failed
            (False, message) with ``cancelled`` - Cancel reached the run
                (#177); the extractor is not started if Cancel came before
                it. See ``_end_cancelled_extraction``.
            (None, reason) - Skipped
        """
        import inspect
        import json
        import shutil
        import time
        from core.logging import get_logger
        from extractors._shared.output_reuse import (
            ReuseDecision,
            check_failed_message,
            last_run_manifest,
            output_reuse_decision,
        )
        from extractors.workers import extraction_outcome, extraction_records, ingestion_run_id

        logger = get_logger("app.services.workers")
        meta = extractor.metadata

        # Check if can run
        run_sig = inspect.signature(extractor.run_extraction)
        run_params = list(run_sig.parameters.keys())

        can_run_sig = inspect.signature(extractor.can_run_extraction)
        can_run_params = list(can_run_sig.parameters.keys())

        try:
            if 'evidence_source_path' in can_run_params:
                can_run, reason = extractor.can_run_extraction(self.evidence_source_path)
            else:
                can_run, reason = extractor.can_run_extraction(self.evidence_fs)
        except Exception as exc:
            # Failed, not skipped: the check did not answer (#220)
            reason = self._phase_raised(meta, "extraction", exc, check_failed_reason(exc))
            self._log_not_run(meta.name, reason, status="error")
            return _ExtractionOutcome(False, reason)

        if not can_run:
            # Refused: recorded with its reason (#168)
            self._log_not_run(meta.name, reason)
            return _ExtractionOutcome(None, reason)

        # Get config and inject standard params
        config = getattr(extractor, '_config', {}).copy()
        config['evidence_id'] = self.evidence_id
        config['evidence_label'] = self.evidence_label
        config['db_manager'] = self.db_manager  # For extractors that need DB access

        # Get output directory
        output_dir = extractor.get_output_dir(self.workspace_dir, evidence_slug)

        start_time = time.time()

        # Smart output reuse: only delete if we need to re-extract. The check
        # also takes the manifest of the run folder whose name sorts last (#191);
        # output of a run that ended with error or cancelled is never reused
        # (#96).
        should_extract = True
        # Set when output that is not reused could not be deleted: the run
        # then fails instead of extracting next to files of the earlier run
        cleanup_error = None
        if output_dir.exists():
            try:
                decision = output_reuse_decision(extractor, output_dir)
            except Exception as e:
                logger.warning(f"Failed to check existing output for {meta.name}: {e}")
                decision = ReuseDecision(False, check_failed_message(e))
            if decision.reuse:
                # Reuse existing output (skip extraction, still log to process_log)
                should_extract = False
                logger.info(f"Reusing existing output for {meta.name}")
            else:
                # An empty folder held no output: its deletion is not logged
                try:
                    holds_output = any(output_dir.iterdir())
                except OSError:
                    holds_output = True
                try:
                    shutil.rmtree(output_dir)
                except Exception as e:
                    logger.warning(f"Failed to remove existing output for {meta.name}: {e}")
                    try:
                        shutil.rmtree(output_dir)
                    except Exception:
                        pass
                    if output_dir.exists():
                        cleanup_error = f"The output of the last run could not be deleted: {e}"
                        self._log_output_not_reused(meta.name, cleanup_error, level="error")
                if cleanup_error is None and holds_output:
                    self._log_output_not_reused(
                        meta.name,
                        f"{decision.reason}; the output folder was deleted with everything in it, to extract again",
                        level=decision.level,
                    )

        # The run id of this extractor run (#168); reused output keeps the
        # one of its manifest
        run_id = new_run_id() if should_extract else ingestion_run_id(extractor, output_dir)
        config['run_id'] = run_id
        self._extraction_run_ids[meta.name] = run_id

        # Log extraction start
        process_log_id = None
        fallback_conn = None  # Used if evidence_logger is unavailable
        command = self._batch_command(reused=not should_extract)
        if self.evidence_logger:
            try:
                process_log_id = self.evidence_logger.log_extraction_start(
                    extractor=meta.name,
                    run_id=run_id,
                    command=command,
                    config=config
                )
            except Exception as e:
                logger.warning(f"Failed to log extraction start: {e}")
        elif self.db_manager:
            try:
                from core.audit_logging import create_process_log_enhanced
                fallback_conn = self.db_manager.get_evidence_conn(
                    self.evidence_id,
                    self.evidence_label
                )
                process_log_id = create_process_log_enhanced(
                    fallback_conn,
                    self.evidence_id,
                    task=f"extract:{meta.name}",
                    command=command,
                    run_id=run_id,
                    extractor_name=meta.name,
                    log_file_path=None,
                )
                fallback_conn.commit()
            except Exception as e:
                logger.warning(f"Failed to log extraction start (fallback): {e}")

        callbacks = self._make_callbacks(meta.name)
        # Cancel reaches this run from here on; a cancel that came before
        # is passed on at once (#177)
        self._track_callbacks(callbacks)
        # When the extractor was started (for the statistics run it starts);
        # None while it was not
        started_at = None

        evidence_conn = None
        try:
            if cleanup_error:
                # Ends through the error handling below (process_log, result)
                raise RuntimeError(cleanup_error)

            # Create evidence_conn once - passed to the extractor in config
            # This enables extractors to use file_list index for fast discovery
            if self.db_manager:
                evidence_conn = self.db_manager.get_evidence_conn(
                    self.evidence_id,
                    self.evidence_label
                )
                config['evidence_conn'] = evidence_conn

            # Build kwargs
            kwargs = {
                'output_dir': output_dir,
                'config': config,
                'callbacks': callbacks,
            }

            if 'evidence_fs' in run_params:
                kwargs['evidence_fs'] = self.evidence_fs
            if 'evidence_source_path' in run_params:
                kwargs['evidence_source_path'] = self.evidence_source_path
            if 'evidence_id' in run_params:
                kwargs['evidence_id'] = self.evidence_id

            # If reusing existing output, short-circuit while still logging
            if not should_extract:
                success = True
                elapsed_sec = time.time() - start_time

                # Track statistics for reused output from manifest
                from core.statistics_collector import DEGRADED_STATUSES, StatisticsCollector
                stats = StatisticsCollector.instance()
                if stats and run_id:
                    stats.start_run(self.evidence_id, self.evidence_label, meta.name, run_id)
                    # Reused output keeps the outcome of the extraction that
                    # wrote it, so a later ingestion cannot show success for a
                    # partial extraction (issue #102).
                    reused_status = "ok"
                    # Read the manifest that last_run_manifest finds (also in
                    # a run folder, #191) to get discovered counts
                    try:
                        manifest_path = last_run_manifest(output_dir)
                        if manifest_path is not None:
                            with open(manifest_path) as f:
                                manifest_data = json.load(f)
                            manifest_status = manifest_data.get("status")
                            if manifest_status in DEGRADED_STATUSES:
                                reused_status = manifest_status
                            # Report discovered items from manifest
                            # Different extractors store different data
                            files = manifest_data.get('files', [])
                            if files:
                                stats.report_discovered(self.evidence_id, meta.name, files=len(files))
                            # For registry: count extracted_hives
                            hives = manifest_data.get('extracted_hives', 0)
                            if hives:
                                stats.report_discovered(self.evidence_id, meta.name, hives=hives)
                    except Exception as e:
                        logger.debug(f"Could not read manifest for stats: {e}")
                    stats.finish_run(self.evidence_id, meta.name, reused_status)
            elif callbacks.is_cancelled():
                # Cancel came while the run was prepared: the extractor is
                # not started (an extractor that does not ask is_cancelled()
                # would run to its end)
                return self._end_cancelled_extraction(
                    meta, output_dir, run_id, process_log_id, fallback_conn,
                    time.time() - start_time, started_at,
                )
            else:
                output_dir.mkdir(parents=True, exist_ok=True)
                started_at = datetime.now()
                success = extractor.run_extraction(**kwargs)
                elapsed_sec = time.time() - start_time

            if started_at is not None and callbacks.is_cancelled():
                # Whatever the extractor returned: Cancel reached it while it ran
                return self._end_cancelled_extraction(
                    meta, output_dir, run_id, process_log_id, fallback_conn,
                    elapsed_sec, started_at,
                )

            # The count and the status of this run (#168): what the run
            # reported to the statistics, and the status of its manifest
            records_extracted = extraction_records(self.evidence_id, meta.name, run_id)
            status, failure_reason = extraction_outcome(success, output_dir, callbacks)
            failed = status not in ("success", "partial")

            # Log extraction result to process_log for card updates
            if self.evidence_logger:
                try:
                    self.evidence_logger.log_extraction_result(
                        extractor=meta.name,
                        run_id=run_id,
                        records=records_extracted,
                        errors=1 if failed else 0,
                        elapsed_sec=elapsed_sec,
                        process_log_id=process_log_id,
                        status=status,
                        reason=failure_reason,
                    )
                except Exception as e:
                    logger.warning(f"Failed to log extraction result: {e}")
            elif process_log_id and fallback_conn:
                try:
                    from core.audit_logging import finalize_process_log_enhanced
                    finalize_process_log_enhanced(
                        fallback_conn,
                        process_log_id,
                        exit_code=1 if failed else 0,
                        stderr=failure_reason,
                        records_extracted=records_extracted,
                        records_ingested=None,
                        warnings_json=None,
                        status=status,
                    )
                    fallback_conn.commit()
                except Exception as e:
                    logger.warning(f"Failed to finalize extraction (fallback): {e}")

            if success:
                return _ExtractionOutcome(True, "")
            else:
                return _ExtractionOutcome(False, "Extraction returned failure")

        except Exception as e:
            elapsed_sec = time.time() - start_time
            if started_at is not None and callbacks.is_cancelled():
                # An extractor that ends with an error after a cancel: still
                # cancelled; the error goes to processing.log here (with the
                # traceback) and through _end_cancelled_extraction to the
                # evidence log, the process_log row, the manifest and the run log
                logger.warning(
                    "Extraction of %s ended with an error after the cancel: %s",
                    meta.name, e, exc_info=True,
                )
                return self._end_cancelled_extraction(
                    meta, output_dir, run_id, process_log_id, fallback_conn,
                    elapsed_sec, started_at, error=str(e) or type(e).__name__,
                )
            logger.exception(f"Extraction error for {meta.name}")

            # Log failed extraction
            records_extracted = extraction_records(self.evidence_id, meta.name, run_id)
            if self.evidence_logger:
                try:
                    self.evidence_logger.log_extraction_result(
                        extractor=meta.name,
                        run_id=run_id,
                        records=records_extracted,
                        errors=1,
                        elapsed_sec=elapsed_sec,
                        process_log_id=process_log_id,
                        status="error",
                        reason=str(e) or type(e).__name__,
                    )
                except Exception as ex:
                    logger.warning(f"Failed to log extraction error: {ex}")
            elif process_log_id and fallback_conn:
                try:
                    from core.audit_logging import finalize_process_log_enhanced
                    finalize_process_log_enhanced(
                        fallback_conn,
                        process_log_id,
                        exit_code=1,
                        stderr=str(e) or type(e).__name__,
                        records_extracted=records_extracted,
                        records_ingested=None,
                        warnings_json=None,
                        status="error",
                    )
                    fallback_conn.commit()
                except Exception as ex:
                    logger.warning(f"Failed to finalize extraction error (fallback): {ex}")
            return _ExtractionOutcome(False, str(e))
        finally:
            # Always close evidence_conn if we created one
            if evidence_conn is not None:
                try:
                    evidence_conn.close()
                except Exception as e:
                    logger.warning(f"Failed to close evidence_conn: {e}")
            if fallback_conn is not None:
                try:
                    fallback_conn.close()
                except Exception:
                    pass

    def _end_cancelled_extraction(
        self, meta, output_dir: Path, run_id: str, process_log_id, fallback_conn,
        elapsed_sec: float, started_at: Optional[datetime], error: Optional[str] = None,
    ) -> "_ExtractionOutcome":
        """
        Record an extraction that Cancel reached (#177).

        The process_log row gets the status ``cancelled``. If the extractor
        was started (``started_at``), the manifest of its run says
        ``cancelled`` (``mark_run_cancelled``; the output folder was emptied
        before the run, so it holds only this run's output), and the
        extraction of a statistics run it started is recorded as
        ``cancelled`` (``StatisticsCollector.cancel_extraction``).

        ``error``: the error the extractor ended with after the cancel. It
        goes to the evidence log, to ``stderr`` of the process_log row, to
        a note in the manifest and to the returned message.

        If the manifest cannot be marked, the evidence log and the run log
        say that the output may be reused or ingested by a later run, and
        the outcome has ``output_unmarked``.
        """
        from extractors._shared.output_reuse import mark_run_cancelled

        if error:
            self._log_to_evidence(
                meta.name, f"Extraction ended with an error after the cancel: {error}", "warning"
            )

        from extractors.workers import extraction_records

        records_extracted = extraction_records(self.evidence_id, meta.name, run_id)
        if self.evidence_logger:
            try:
                self.evidence_logger.log_extraction_result(
                    extractor=meta.name,
                    run_id=run_id,
                    records=records_extracted,
                    errors=1,
                    elapsed_sec=elapsed_sec,
                    process_log_id=process_log_id,
                    status="cancelled",
                    reason=error,
                )
            except Exception as e:
                _worker_logger.warning("Failed to log the cancelled extraction of %s: %s", meta.name, e)
        elif process_log_id and fallback_conn:
            try:
                from core.audit_logging import finalize_process_log_enhanced
                finalize_process_log_enhanced(
                    fallback_conn,
                    process_log_id,
                    exit_code=1,
                    stderr=error or None,
                    records_extracted=records_extracted,
                    records_ingested=None,
                    warnings_json=None,
                    status="cancelled",
                )
                fallback_conn.commit()
            except Exception as e:
                _worker_logger.warning(
                    "Failed to finalize the cancelled extraction of %s (fallback): %s", meta.name, e
                )

        if started_at is None:
            return _ExtractionOutcome(False, "it was not started", cancelled=True)

        output_unmarked = False
        try:
            mark = mark_run_cancelled(
                output_dir,
                "The run was cancelled while this extraction ran",
                extractor_name=meta.name,
                run_id=run_id,
                error=error,
            )
        except Exception as e:
            output_unmarked = True
            _worker_logger.warning(
                "Could not mark the output of %s as cancelled: %s", meta.name, e, exc_info=True
            )
            text = (
                f"The output of the cancelled run could not be marked as cancelled ({e}): "
                "it may be reused or ingested by a later run as if it were complete"
            )
            self._log_to_evidence(meta.name, text, "error")
            self.log_message.emit(f"[{meta.name}] ⚠️ {text}")
        else:
            if mark.action == "rewritten":
                self._log_to_evidence(
                    meta.name,
                    "The manifest of the cancelled run now says 'cancelled' "
                    f"(status written by the extractor: {mark.written_status!r})",
                    "warning",
                )
            elif mark.action == "replaced_unreadable":
                self._log_to_evidence(
                    meta.name,
                    "The manifest of the cancelled run could not be read; it was kept as "
                    f"{mark.unreadable_copy.name} and a manifest that says 'cancelled' "
                    "was written in its place",
                    "warning",
                )
            elif mark.action == "written":
                self._log_to_evidence(
                    meta.name,
                    "The cancelled run left no manifest.json; a manifest.json that says "
                    "'cancelled' was written to the output folder",
                    "info",
                )
            if error:
                self._log_to_evidence(
                    meta.name,
                    "The error was added to the notes of the manifest of the cancelled run",
                    "info",
                )

        try:
            from core.statistics_collector import StatisticsCollector
            stats = StatisticsCollector.instance()
            run_stats = stats.get_stats(self.evidence_id, meta.name) if stats else None
            if (
                run_stats is not None
                and run_stats.started_at is not None
                and run_stats.started_at >= started_at
            ):
                # Only a statistics run this extraction started
                stats.cancel_extraction(self.evidence_id, meta.name)
        except Exception as e:
            _worker_logger.warning("Could not record the statistics of %s as cancelled: %s", meta.name, e)

        parts = []
        if error:
            parts.append(f"it ended with an error after the cancel: {error}")
        parts.append(_OUTPUT_UNMARKED_TEXT if output_unmarked else "its output is not reused or ingested")
        return _ExtractionOutcome(
            False, "; ".join(parts), cancelled=True, output_unmarked=output_unmarked,
        )

    def _batch_command(self, *, reused: bool = False) -> str:
        """The ``command`` of a process_log row of this batch (#168)."""
        command = f"batch_id={self.batch_id}"
        if reused:
            command += "; the output of the run was reused, not extracted again"
        return command

    def _log_not_run(
        self, extractor_name: str, reason: str, *, status: str = "skipped",
        run_id: Optional[str] = None,
    ) -> None:
        """
        Write the process_log row of a step that did not run (#168): refused
        (``skipped``) or with a check that failed (``error``; the caller
        has written the error to the evidence log).

        ``run_id``: the run the step belonged to (an ingestion: the run of
        the output); a new id when it has none.
        """
        if not self.evidence_logger:
            return
        try:
            # A failed check is in the evidence log already (_phase_raised)
            self.evidence_logger.log_not_run(
                extractor_name, run_id or new_run_id(), reason,
                status=status, command=self._batch_command(), log=status != "error",
            )
        except Exception as exc:
            _worker_logger.warning(
                "Failed to record in process_log that %s did not run: %s", extractor_name, exc
            )

    def _log_to_evidence(self, extractor_name: str, message: str, level: str) -> None:
        """Write ``message`` to the evidence log, if there is one."""
        if not self.evidence_logger:
            return
        try:
            self.evidence_logger.log_message(message, level=level, extractor=extractor_name)
        except Exception as exc:
            _worker_logger.warning("Failed to write to the evidence log for %s: %s", extractor_name, exc)

    def _log_ingestion_changes(self, outcome) -> None:
        """Say in the log box what a kept ingestion did to earlier rows, tags and pictures."""
        result = getattr(outcome, "result", None)
        if result is None:
            return
        for line in result.change_lines():
            self.log_message.emit(f"    {line}")

    def _run_single_ingestion(self, extractor, evidence_slug: str, batch_id: str) -> tuple:
        """
        Run ingestion phase for a single extractor.

        The ingestion belongs to the run whose output it reads (#168): its
        process_log row and its rows take the run id of that output's
        manifest (the id of this batch's extraction if the manifest has
        none). An ingestion that is refused, or whose check fails, gets a
        row too.

        Args:
            extractor: Extractor instance
            evidence_slug: Evidence slug for output directory
            batch_id: The id of this batch, in the command of the row

        Returns:
            An ``_IngestionOutcome``: a pair as below, with the
            ``IngestionResult`` of the ingestion in ``result`` (None when
            the ingestion did not run or the worker itself failed).

            (True, "") - Kept: ``result.status`` is ``success`` or ``partial``
            (False, error_message) - Failed or cancelled, nothing changed;
                the message is the reason of the result (for a stand-in
                without one: the error it reported with ``on_error``, ""
                if none)
            (None, reason) - Skipped
        """
        import inspect
        import time
        from core.logging import get_logger
        from extractors._shared.output_reuse import unusable_output_message, unusable_run_status
        from extractors.workers import ingestion_run_id

        logger = get_logger("app.services.workers")
        meta = extractor.metadata
        ingest_name = f"{meta.name}:ingest"
        evidence_conn = None

        # Get output directory
        output_dir = extractor.get_output_dir(self.workspace_dir, evidence_slug)
        run_id = ingestion_run_id(extractor, output_dir, self._extraction_run_ids.get(meta.name))

        # Output of a run that ended with error or cancelled is not ingested
        # (#96); some extractors report success for a cancelled run. The
        # message has no manifest notes: run() searches skip reasons for
        # "already exists", and the run's reason is already in this run's log.
        unusable_status = unusable_run_status(output_dir)
        if unusable_status:
            reason = unusable_output_message(meta.display_name, unusable_status)
            self._log_not_run(ingest_name, reason, run_id=run_id)
            return (None, reason)

        # Check if can run ingestion
        can_run_sig = inspect.signature(extractor.can_run_ingestion)
        can_run_params = list(can_run_sig.parameters.keys())

        if 'output_dir' in can_run_params:
            try:
                can_run, reason = extractor.can_run_ingestion(output_dir)
            except Exception as exc:
                # Failed, not skipped: the check did not answer (#220)
                reason = self._phase_raised(meta, "ingestion", exc, check_failed_reason(exc))
                self._log_not_run(ingest_name, reason, status="error", run_id=run_id)
                return _IngestionOutcome(False, reason)
        else:
            # Fallback: check if has output
            try:
                can_run = extractor.has_existing_output(output_dir)
                reason = "No output to ingest" if not can_run else ""
            except Exception as e:
                reason = f"Failed to check output: {e}"
                self._log_not_run(ingest_name, reason, status="error", run_id=run_id)
                return (False, reason)

        if not can_run:
            # Refused: recorded with its reason (#168)
            self._log_not_run(ingest_name, reason, run_id=run_id)
            return (None, reason)

        # Check if should skip based on mode
        if self.overwrite_mode == 'skip_existing':
            try:
                evidence_conn = self.db_manager.get_evidence_conn(
                    self.evidence_id,
                    self.evidence_label
                )
                has_data = self._has_existing_data(extractor, evidence_conn)
                evidence_conn.close()
                evidence_conn = None

                if has_data:
                    reason = "Data already exists (skip mode)"
                    self._log_not_run(ingest_name, reason, run_id=run_id)
                    return (None, reason)
            except Exception as e:
                logger.warning(f"Failed to check existing data: {e}")
                if evidence_conn:
                    evidence_conn.close()
                    evidence_conn = None

        # Get config and add run_id + evidence context. The mode is not
        # passed on: every ingestion replaces the extractor's earlier rows
        config = dict(getattr(extractor, '_config', {}))
        config['run_id'] = run_id
        config['evidence_id'] = self.evidence_id
        config['evidence_label'] = self.evidence_label

        # Wired as for the extraction (#154): a message and an error of the
        # ingestion reach the evidence log and the log box of the run
        callbacks = self._make_callbacks(meta.name)
        # Cancel reaches the ingestion from here on; the ingestion frame
        # then rolls it back (#155, #177)
        self._track_callbacks(callbacks)

        start_time = time.time()
        evidence_conn = None
        process_log_id = None

        try:
            # Get evidence connection FIRST to ensure database exists with migrations
            evidence_conn = self.db_manager.get_evidence_conn(
                self.evidence_id,
                self.evidence_label
            )

            # Now we can log ingestion start (database exists with process_log table)
            if self.evidence_logger:
                try:
                    process_log_id = self.evidence_logger.log_extraction_start(
                        extractor=ingest_name,
                        run_id=run_id,
                        command=self._batch_command(),
                        config=config
                    )
                except Exception as e:
                    logger.warning(f"Failed to log ingestion start: {e}")

            raw = extractor.run_ingestion(
                output_dir=output_dir,
                evidence_conn=evidence_conn,
                evidence_id=self.evidence_id,
                config=config,
                callbacks=callbacks
            )
            elapsed_sec = time.time() - start_time

            # Status, records and reason come from the result (#155): every
            # extractor returns an IngestionResult. None is what a stand-in
            # without a result returns; run() reads it as skipped.
            result = None if raw is None else as_ingestion_result(raw)
            kept = result is not None and result.ok

            # Log ingestion result to process_log for card updates
            if self.evidence_logger and run_id:
                try:
                    self.evidence_logger.log_ingestion_complete(
                        extractor=f"{meta.name}:ingest",
                        run_id=run_id,
                        records_ingested=result.records if kept else 0,
                        errors=0 if kept else 1,
                        elapsed_sec=elapsed_sec,
                        process_log_id=process_log_id,
                        status=result.status if result is not None else "error",
                        reason=result.stored_reason() if result is not None else None,
                    )
                except Exception as e:
                    logger.warning(f"Failed to log ingestion result: {e}")

            if result is None:
                # Not a reported error as the reason: run() searches skip
                # reasons for "already exists"
                return _IngestionOutcome(None, "")
            if result.status == "cancelled":
                return _IngestionOutcome(False, "Cancelled; the database was not changed", result)
            if not result.ok:
                # A failed ingestion names its reason: the one of the result,
                # or for a stand-in the error it reported (#154)
                if isinstance(raw, IngestionResult):
                    reason = result.short_reason()
                else:
                    reason = callbacks.reported_error()
                return _IngestionOutcome(False, reason, result)
            return _IngestionOutcome(True, "", result)
        except Exception as e:
            logger.exception(f"Ingestion failed for {meta.name}")
            elapsed_sec = time.time() - start_time

            # Worked out before the report below: it names what the
            # ingestion reported itself when the exception has no text
            text = str(e)
            message = text or callbacks.reported_error() or type(e).__name__
            # The reason goes to the evidence log and the log box as a
            # reported error does (#154), unless the ingestion reported it
            # already; the traceback is in processing.log (logger.exception)
            already_reported = callbacks.has_reported(text) if text else bool(callbacks.reported_error())
            if not already_reported:
                try:
                    callbacks.on_error(
                        "Ingestion failed", f"{type(e).__name__}: {text}" if text else type(e).__name__
                    )
                except Exception as ex:
                    logger.warning(f"Failed to report ingestion error: {ex}")

            # Log failed ingestion
            if self.evidence_logger and run_id:
                try:
                    self.evidence_logger.log_ingestion_complete(
                        extractor=f"{meta.name}:ingest",
                        run_id=run_id,
                        records_ingested=0,
                        errors=1,
                        elapsed_sec=elapsed_sec,
                        process_log_id=process_log_id,
                        status="error",
                        reason=message,
                    )
                except Exception as ex:
                    logger.warning(f"Failed to log ingestion error: {ex}")
            return _IngestionOutcome(False, message)
        finally:
            if evidence_conn:
                try:
                    evidence_conn.close()
                except Exception as e:
                    logger.warning(f"Failed to close evidence_conn: {e}")

    def _log_output_not_reused(self, extractor_name: str, message: str, level: str = "warning") -> None:
        """
        Write to the run log and the evidence log what happened to the output
        of the last run when it was not reused (#96): that it was deleted,
        with the reason of ``output_reuse_decision`` (#191), or that it could
        not be deleted.
        """
        self.log_message.emit(f"[{extractor_name}] {message}")
        if self.evidence_logger:
            try:
                self.evidence_logger.log_message(message, level=level, extractor=extractor_name)
            except Exception as exc:
                from core.logging import get_logger
                get_logger("app.services.workers").warning(
                    "Failed to log output not reused for %s: %s", extractor_name, exc
                )

    def _has_existing_data(self, extractor, evidence_conn) -> bool:
        """Check if extractor has data in database."""
        from core.logging import get_logger
        logger = get_logger("app.services.workers")
        meta = extractor.metadata

        # Map extractor names to their primary tables
        table_map = {
            'browser_history': 'browser_history',
            'browser_cookies': 'cookies',
            'browser_bookmarks': 'bookmarks',
            'browser_downloads': 'browser_downloads',
            'browser_autofill': 'autofill',
            'browser_credentials': 'credentials',
            'browser_sessions': 'session_windows',
            'browser_permissions': 'site_permissions',
            'browser_media': 'media_playback',
            'browser_extensions': 'browser_extensions',
            'browser_storage': 'local_storage',
            'sync_data': 'sync_data',
            'transport_security': 'hsts_entries',
            'browser_carver': 'browser_history',
            'jump_lists': 'jump_list_entries',
            'browser_favicons': 'favicons',
            'safari': 'browser_history',
            'cache_simple': 'browser_cache_inventory',
            'registry': 'os_indicators',
            'bulk_extractor': 'urls',
            'foremost_carver': 'images',
            'scalpel': 'images',
            'bulk_extractor_images': 'images',
        }

        table = table_map.get(meta.name)
        if not table:
            return False

        try:
            cursor = evidence_conn.cursor()
            cursor.execute(
                f"SELECT COUNT(*) FROM {table} WHERE evidence_id = ?",
                (self.evidence_id,)
            )
            count = cursor.fetchone()[0]
            return count > 0
        except Exception as e:
            logger.warning(f"Failed to check existing data for {meta.name}: {e}")
            return False


# =============================================================================
# Case-Wide Extract & Ingest Worker
# =============================================================================


class CaseWideExtractAndIngestWorker(QThread):
    """
    Background worker for case-wide extraction and ingestion.

    Orchestrates ExtractAndIngestWorker for each evidence sequentially.
    Each evidence is fully processed (extract + ingest all extractors) before
    moving to the next, maintaining resource efficiency and evidence isolation.

    Signals:
        evidence_started(int, str): evidence_id, label
        evidence_finished(int, str, bool, str): evidence_id, label, success, message
        progress(int, int, str): current_phase, total_phases, message
        batch_finished(dict): Summary {succeeded: [], partial: [], failed: [],
            skipped: [], cancelled: [], run_cancelled: bool, run_id: str};
            ``partial`` holds the evidences without failed extractors in
            which at least one extractor ended ``partial`` (issue #107);
            ``cancelled`` holds the evidence whose run was cancelled: an
            entry with ``evidence_id``, ``label``, ``cancelled`` (the
            (display name, reason) of its extractors that were cancelled
            while they ran or before they started), and ``succeeded``,
            ``partial``, ``failed`` and ``skipped`` as the sub-worker
            reported them; ``run_cancelled`` says whether the run was
            cancelled, also between two evidences (issue #177). An entry
            under ``failed`` has ``error`` when the run of its evidence
            ended on an error (issue #220).
        log_message(int, str): evidence_id, message
        run_error(str): ``run()`` ended on an error that nothing else
            caught; ``batch_finished`` is not emitted then (issue #220).

    An evidence whose run ended on an error counts as failed, and the run
    goes on with the next evidence (issue #220).
    """

    evidence_started = Signal(int, str)  # evidence_id, label
    evidence_finished = Signal(int, str, bool, str)  # evidence_id, label, success, message
    progress = Signal(int, int, str)  # current_phase, total_phases, message
    batch_finished = Signal(dict)  # Summary dict
    log_message = Signal(int, str)  # evidence_id, message
    run_error = Signal(str)  # the error run() ended on; no batch_finished

    def __init__(
        self,
        evidence_ids: List[int],
        extractor_names: List[str],
        extractor_configs: Optional[Dict[str, Dict[str, Any]]],
        case_data: CaseDataAccess,
        case_path: Path,
        db_manager: DatabaseManager,
        overwrite_mode: str = 'overwrite',  # 'overwrite' or 'skip_existing'
        audit_logger: Optional["AuditLogger"] = None,
        parent=None
    ):
        super().__init__(parent)
        self.evidence_ids = evidence_ids
        self.extractor_names = extractor_names
        self.extractor_configs = extractor_configs or {}
        self.case_data = case_data
        self.case_path = case_path
        self.db_manager = db_manager
        self.overwrite_mode = overwrite_mode
        self.audit_logger = audit_logger
        self._cancelled = False
        self._current_sub_worker = None
        # cancel() (GUI thread) reaches the sub-worker of the evidence or,
        # if it comes before that one is set, run() passes it on (#177)
        self._cancel_lock = threading.Lock()
        self._progress_current = 0
        self._progress_total = 0

    def cancel(self):
        """Request cancellation - also cancels current sub-worker."""
        with self._cancel_lock:
            self._cancelled = True
            sub_worker = self._current_sub_worker
        if sub_worker:
            sub_worker.cancel()

    def run(self):
        """
        Run extraction + ingestion for all evidences (``_run_evidences``).

        An error that nothing else caught ends the run without
        ``batch_finished``: it goes to processing.log with the traceback, and
        ``run_error`` reports it, so that the dialog of the run is closed
        (issue #220).
        """
        try:
            self._run_evidences()
        except Exception as exc:
            text = _error_text(exc)
            _worker_logger.exception("Case-wide extract & ingest ended on an error")
            self.log_message.emit(0, f"❌ Case-wide processing ended on an error: {text}")
            self.run_error.emit(text)

    def _run_evidences(self):
        """Run extraction + ingestion for all evidences."""
        from core.logging import get_logger
        from extractors import ExtractorRegistry

        # ExtractAndIngestWorker is now in this same module

        logger = get_logger("app.workers.case_wide")
        registry = ExtractorRegistry()
        # The batch id of the case-wide run: the process_log rows of every
        # evidence name it; each extractor run has a run id of its own (#168)
        run_id = new_run_id()

        # Resolve extractor names once and compute total phases
        resolved_names = []
        phases_per_evidence = 0
        for name in self.extractor_names:
            ext = registry.get(name)
            if ext and ext.metadata.can_extract:
                resolved_names.append(name)
                # Each extractor = 1 extract phase + 1 ingest phase (if can_ingest)
                phases_per_evidence += 1 + (1 if ext.metadata.can_ingest else 0)

        self._progress_total = max(phases_per_evidence * len(self.evidence_ids), 1)

        results = {
            'succeeded': [],
            'partial': [],
            'failed': [],
            'skipped': [],
            'cancelled': [],
            'run_id': run_id
        }

        total_evidences = len(self.evidence_ids)
        logger.info(f"Case-wide extract & ingest starting: {total_evidences} evidences, {len(resolved_names)} extractors")

        for ev_idx, evidence_id in enumerate(self.evidence_ids):
            if self._cancelled:
                self.log_message.emit(0, "❌ Case-wide operation cancelled")
                break

            # Fetch FULL evidence data (includes partition_index for mounting)
            evidence = self.case_data.get_evidence(evidence_id)
            if not evidence:
                results['skipped'].append({
                    'evidence_id': evidence_id,
                    'reason': 'Evidence not found'
                })
                continue

            evidence_label = evidence.get('label', f'Evidence {evidence_id}')

            self.evidence_started.emit(evidence_id, evidence_label)
            self.progress.emit(
                self._progress_current,
                self._progress_total,
                f"Processing {evidence_label} ({ev_idx + 1}/{total_evidences})"
            )
            self.log_message.emit(evidence_id,
                f"🔄 Starting case-wide processing for: {evidence_label}")

            # Mount evidence filesystem
            evidence_fs = self._mount_evidence(evidence)
            if evidence_fs is None:
                self.log_message.emit(evidence_id,
                    f"⚠️ Could not mount filesystem - continuing without FS access")

            # Build extractor instances and apply case-wide config overrides
            extractors = []
            name_to_display = {}
            for name in resolved_names:
                ext = registry.get(name)
                if ext and ext.metadata.can_extract:
                    if name in self.extractor_configs:
                        ext._config = deepcopy(self.extractor_configs[name])
                    extractors.append(ext)
                    name_to_display[name] = ext.metadata.display_name

            if not extractors:
                results['skipped'].append({
                    'evidence_id': evidence_id,
                    'label': evidence_label,
                    'reason': 'No valid extractors selected'
                })
                self._unmount_evidence(evidence_fs)
                continue

            # Get evidence logger for audit trail (same as per-evidence runs)
            evidence_logger = None
            if self.audit_logger:
                try:
                    # Ensure evidence DB exists/migrations applied before logger use
                    conn = self.db_manager.get_evidence_conn(evidence_id, evidence_label)
                    conn.close()
                    evidence_db_path = self.db_manager.evidence_db_path(evidence_id, evidence_label)
                    evidence_logger = self.audit_logger.get_evidence_logger(evidence_id, evidence_db_path)
                except Exception as e:
                    logger.warning(f"Could not get evidence logger: {e}")
                    self.log_message.emit(evidence_id, f"⚠️ Could not get evidence logger: {e}")

            # Create sub-worker for this evidence (reuses existing ExtractAndIngestWorker)
            source_path = Path(evidence.get('source_path', ''))

            sub_worker = ExtractAndIngestWorker(
                extractors=extractors,
                evidence_fs=evidence_fs,
                evidence_source_path=source_path,
                evidence_id=evidence_id,
                evidence_label=evidence_label,
                workspace_dir=self.case_path,
                db_manager=self.db_manager,
                overwrite_mode=self.overwrite_mode,
                evidence_logger=evidence_logger,
                parent=None,  # No parent - we manage lifecycle
                batch_id=run_id,
            )
            with self._cancel_lock:
                self._current_sub_worker = sub_worker
                cancelled_before = self._cancelled
            if cancelled_before:
                # Cancel came while the evidence was prepared: no extractor starts
                sub_worker.cancel()

            sub_results = {
                "succeeded": [],
                "partial": [],
                "failed": [],
                "skipped": [],
                "cancelled": False,
                "cancelled_extractors": [],
                # The error the run of the evidence ended on (#220)
                "error": None,
            }

            # Connect sub-worker signals for logging, progress, and results
            # NOTE: ExtractAndIngestWorker.log_message is Signal(str), not (int, str)
            self._current_sub_worker.log_message.connect(
                lambda msg, eid=evidence_id: self.log_message.emit(eid, msg)
            )

            # extractor_started(int index, str name, str phase)
            self._current_sub_worker.extractor_started.connect(
                lambda idx, name, phase, eid=evidence_id, lbl=evidence_label, n2d=name_to_display: (
                    self._on_extractor_started(eid, lbl, n2d.get(name, name), phase)
                )
            )

            # extractor_finished(int index, str name, str phase, bool success, str message)
            self._current_sub_worker.extractor_finished.connect(
                lambda idx, name, phase, ok, msg, eid=evidence_id, lbl=evidence_label, n2d=name_to_display: (
                    self._on_extractor_finished(eid, lbl, n2d.get(name, name), phase, ok, msg)
                )
            )

            # batch_finished(list succeeded, list partial, list skipped, list failed,
            #                bool cancelled, list cancelled_extractors)
            # succeeded/partial: list of display_name strings
            # skipped/failed/cancelled_extractors: list of (display_name, reason) tuples
            self._current_sub_worker.batch_finished.connect(
                lambda succ, part, skip, fail, cancel, cancelled_extractors: sub_results.update({
                    "succeeded": succ,  # List of display_name strings
                    "partial": part,    # List of display_name strings
                    "skipped": skip,    # List of (display_name, reason) tuples
                    "failed": fail,     # List of (display_name, reason) tuples
                    "cancelled": cancel,
                    "cancelled_extractors": cancelled_extractors,
                })
            )

            # Without batch_finished: the evidence counts as failed (#220)
            self._current_sub_worker.run_error.connect(
                lambda text: sub_results.update({"error": text})
            )

            # Run sub-worker synchronously (we're already in a thread)
            # Note: ExtractAndIngestWorker.run() can be called directly
            self._current_sub_worker.run()

            # Collect results from sub-worker (accurate evidence-level status)
            if self._cancelled or sub_results["cancelled"]:
                # Not skipped: the summary counts it as cancelled, names the
                # extractors that were cancelled while they ran or before
                # they started, and lists its partial runs (#177)
                results['cancelled'].append({
                    'evidence_id': evidence_id,
                    'label': evidence_label,
                    'cancelled': sub_results["cancelled_extractors"],
                    'succeeded': sub_results["succeeded"],
                    'partial': sub_results["partial"],
                    'failed': sub_results["failed"],
                    'skipped': sub_results["skipped"],
                })
                self.evidence_finished.emit(evidence_id, evidence_label, False, "Cancelled")
                self._unmount_evidence(evidence_fs)
                break
            self._add_evidence_result(results, evidence_id, evidence_label, sub_results)

            self._current_sub_worker = None

            # Cleanup
            self._unmount_evidence(evidence_fs)
            self.log_message.emit(evidence_id,
                f"✅ Finished processing: {evidence_label}")

        logger.info(f"Case-wide processing complete: {len(results['succeeded'])} succeeded, "
                   f"{len(results['partial'])} partial, "
                   f"{len(results['failed'])} failed, {len(results['skipped'])} skipped, "
                   f"{len(results['cancelled'])} cancelled")
        # Also True for a cancel that came between two evidences
        results['run_cancelled'] = self._cancelled or bool(results['cancelled'])
        self.batch_finished.emit(results)

    def _add_evidence_result(
        self,
        results: Dict[str, Any],
        evidence_id: int,
        evidence_label: str,
        sub_results: Dict[str, Any],
    ) -> None:
        """
        Group one evidence that was not cancelled by the outcome of its extractors.

        - its run ended on an error (``error``) -> ``failed`` (issue #220)
        - an extractor failed -> ``failed``
        - else an extractor ended ``partial`` -> ``partial`` (issue #107)
        - else an extractor succeeded -> ``succeeded``
        - else -> ``skipped`` ("All extractors skipped")

        The entries under ``failed`` and ``partial`` name the partial
        extractors, so that the summary can list them per evidence.
        """
        succeeded = sub_results.get("succeeded", [])
        partial = sub_results.get("partial", [])
        failed = sub_results.get("failed", [])
        skipped = sub_results.get("skipped", [])
        error = sub_results.get("error")

        if error:
            # The run of the evidence ended without reporting its
            # extractors; the error is in its evidence log (#220)
            results['failed'].append({
                'evidence_id': evidence_id,
                'label': evidence_label,
                'succeeded': succeeded,
                'partial': partial,
                'failed': failed,
                'skipped': skipped,
                'error': error,
            })
            self.evidence_finished.emit(
                evidence_id, evidence_label, False, f"The run ended on an error: {error}"
            )
        elif failed:
            results['failed'].append({
                'evidence_id': evidence_id,
                'label': evidence_label,
                'succeeded': succeeded,
                'partial': partial,
                'failed': failed,
                'skipped': skipped,
            })
            self.evidence_finished.emit(
                evidence_id,
                evidence_label,
                False,
                f"{len(failed)} extractor(s) failed"
            )
        elif partial:
            results['partial'].append({
                'evidence_id': evidence_id,
                'label': evidence_label,
                'succeeded': succeeded,
                'partial': partial,
                'skipped': skipped,
            })
            self.evidence_finished.emit(
                evidence_id,
                evidence_label,
                True,
                f"{len(succeeded) + len(partial)} extractor(s) completed, {len(partial)} partial"
            )
        elif succeeded:
            results['succeeded'].append({
                'evidence_id': evidence_id,
                'label': evidence_label,
                'succeeded': succeeded,
                'skipped': skipped,
            })
            self.evidence_finished.emit(
                evidence_id,
                evidence_label,
                True,
                f"{len(succeeded)} extractor(s) completed"
            )
        else:
            results['skipped'].append({
                'evidence_id': evidence_id,
                'label': evidence_label,
                'reason': 'All extractors skipped'
            })
            self.evidence_finished.emit(evidence_id, evidence_label, False, "All extractors skipped")

    def _on_extractor_started(self, evidence_id: int, evidence_label: str, display_name: str, phase: str):
        """Handle extractor start - update progress message."""
        msg = f"{evidence_label}: {phase.title()} {display_name}"
        self.progress.emit(self._progress_current, self._progress_total, msg)

    def _on_extractor_finished(self, evidence_id: int, evidence_label: str, display_name: str, phase: str, ok: bool, message: str):
        """Handle extractor finish - update progress counter."""
        self._progress_current += 1
        status = "✅" if ok else "❌"
        msg = f"{status} {evidence_label}: {phase.title()} {display_name}"
        self.progress.emit(self._progress_current, self._progress_total, msg)

    def _mount_evidence(self, evidence: Dict[str, Any]):
        """Mount evidence filesystem using partition_index from evidence data."""
        source_path_str = evidence.get('source_path', '')
        if not source_path_str:
            return None

        source_path = Path(source_path_str)
        if not source_path.exists():
            return None

        if source_path.is_dir():
            try:
                return MountedFS(source_path)
            except Exception:
                return None

        if source_path.suffix.lower() in ['.e01', '.e02', '.e03']:
            try:
                segments = find_ewf_segments(source_path)
                # Use partition_index from evidence data (from get_evidence())
                partition_index = evidence.get('partition_index')
                if partition_index is None:
                    partition_index = -1  # Auto-detect
                return PyEwfTskFS(segments, partition_index=partition_index)
            except Exception as e:
                from core.logging import get_logger
                logger = get_logger("app.workers.case_wide")
                logger.warning(f"Mount error for evidence {evidence.get('id')}: {e}")
                return None

        return None

    def _unmount_evidence(self, evidence_fs):
        """Cleanup evidence filesystem."""
        if evidence_fs and hasattr(evidence_fs, 'close'):
            try:
                evidence_fs.close()
            except Exception:
                pass


# -----------------------------------------------------------------------------
# Report Build Task — runs report/appendix generation off the GUI thread
# -----------------------------------------------------------------------------

class ReportBuildTask(BaseTask):
    """Background task for building report HTML and generating PDFs.

    Emits ``progress(percent, message)`` signals so the UI can show a
    ``QProgressDialog``.  Supports cooperative cancellation via
    :meth:`cancel`.

    The task owns the heavy lifting:

    1. ``ReportBuilder.load_sections_from_db()`` / ``load_appendix_from_db()``
       (which generates thumbnails in parallel for image appendix modules)
    2. ``ReportBuilder.render_html()``
    3. ``ReportGenerator.generate_pdf()`` / ``generate_pdf_pair()``

    **Result signal payload:** ``dict`` with keys ``mode``, ``report_path``,
    ``appendix_path`` (paths may be ``None`` depending on mode).
    """

    def __init__(
        self,
        builder_factory: callable,
        generator: "ReportGenerator",
        mode: "ReportMode",
        report_path: Optional[Path] = None,
        appendix_path: Optional[Path] = None,
        audit_db_path: Optional[Path] = None,
        audit_evidence_id: Optional[int] = None,
    ) -> None:
        """
        Args:
            builder_factory: A zero-arg callable that creates a configured
                :class:`ReportBuilder`.  We call it *inside* ``run_task()``
                to ensure the SQLite connection is used only from the worker
                thread.
            generator: A :class:`ReportGenerator` instance (thread-safe).
            mode: Which report parts to generate.
            report_path: Destination for the report PDF (if applicable).
            appendix_path: Destination for the appendix PDF (if applicable).
            audit_db_path: Evidence DB path used to open a worker-local
                connection for process_log audit entries.
            audit_evidence_id: Evidence ID used for process_log audit entries.
        """
        super().__init__()
        self._builder_factory = builder_factory
        self._generator = generator
        self._mode = mode
        self._report_path = report_path
        self._appendix_path = appendix_path
        self._audit_db_path = audit_db_path
        self._audit_evidence_id = audit_evidence_id
        self._audit_conn: Optional[sqlite3.Connection] = None

    # Expose a progress bridge compatible with ReportBuilder's callback API
    def _progress_bridge(self, pct: int, msg: str) -> None:
        """Forward progress from ReportBuilder / modules to Qt signals."""
        self.report_progress(pct, msg)

    def _audit_start_external_invocation(self, task: str, command: str) -> Optional[int]:
        """Create the process_log row before launching an external tool."""
        if self._audit_conn is None or self._audit_evidence_id is None:
            _worker_logger.warning("Dropping report render audit start: no audit connection configured for %s", task)
            return None
        return create_process_log(
            self._audit_conn,
            self._audit_evidence_id,
            task,
            command,
        )

    def _audit_finish_external_invocation(
        self,
        log_id: Optional[int],
        event: "ExternalInvocation",
    ) -> None:
        """Finalize the process_log row after the external tool exits."""
        if log_id is None:
            return
        finalize_process_log(
            self._audit_conn,
            log_id,
            exit_code=event.exit_code,
            stdout=event.stdout,
            stderr=event.stderr,
        )

    def run_task(self) -> Dict[str, Any]:
        from reports.generator import AppendixRenderError, AppendixRenderPlan, ReportMode

        self.report_progress(0, "Preparing report builder…")
        builder = self._builder_factory()
        if self._audit_db_path is not None and self._audit_evidence_id is not None:
            self._audit_conn = sqlite3.connect(self._audit_db_path, check_same_thread=False)

        mode = self._mode
        appendix_plan = None
        appendix_fallback_html: Optional[str] = None

        result: Dict[str, Any] = {
            "mode": mode,
            "report_path": None,
            "appendix_path": None,
            "appendix_renderer": None,
            "appendix_note": None,
        }

        try:
            # ── Load data ─────────────────────────────────────────────────
            if mode != ReportMode.APPENDIX_ONLY:
                self.raise_if_cancelled()
                self.report_progress(2, "Loading report sections…")
                builder.load_sections_from_db()

            if mode != ReportMode.REPORT_ONLY:
                self.raise_if_cancelled()
                self.report_progress(5, "Loading appendix modules…")
                builder.load_appendix_from_db(
                    progress_callback=self._progress_bridge,
                    cancelled_fn=self.is_cancelled,
                )
                running_as_root = hasattr(os, "geteuid") and os.geteuid() == 0
                if self._audit_conn is None or self._audit_evidence_id is None:
                    if self._generator.can_generate_pdf:
                        appendix_plan = AppendixRenderPlan(
                            renderer="weasyprint",
                            note="Chromium appendix rendering disabled because audit logging is not configured; using slower WeasyPrint fallback.",
                        )
                    else:
                        raise RuntimeError(
                            "Appendix PDF generation requires audit logging for Chromium rendering, "
                            "and WeasyPrint is not available for fallback."
                        )
                else:
                    appendix_plan = self._generator.plan_appendix_render(
                        audit_start_cb=self._audit_start_external_invocation,
                        audit_finish_cb=self._audit_finish_external_invocation,
                    )
                    if appendix_plan.renderer == "unavailable":
                        raise ImportError(appendix_plan.note or "Appendix PDF generation is unavailable.")
                    if running_as_root and appendix_plan.renderer == "chromium":
                        root_note = (
                            "Chromium appendix rendering is disabled while SurfSifter runs as root because "
                            "Chromium sandboxing would be unavailable."
                        )
                        if self._generator.can_generate_pdf:
                            _worker_logger.warning("%s Falling back to WeasyPrint.", root_note)
                            appendix_plan = AppendixRenderPlan(
                                renderer="weasyprint",
                                note=f"{root_note} Using slower WeasyPrint fallback instead.",
                                audit_events=appendix_plan.audit_events,
                            )
                        else:
                            raise RuntimeError(
                                f"{root_note} Run SurfSifter as a non-root user or install WeasyPrint."
                            )

            self.raise_if_cancelled()

            # ── Render HTML ───────────────────────────────────────────────
            self.report_progress(82, "Rendering HTML…")
            appendix_renderer = appendix_plan.renderer if appendix_plan is not None else "weasyprint"
            html_result = builder.render_html(mode, appendix_renderer=appendix_renderer)
            if appendix_plan is not None and appendix_plan.renderer == "chromium":
                appendix_fallback_html = builder.render_appendix_html(renderer="weasyprint")

            self.raise_if_cancelled()

            # ── Generate PDF(s) ──────────────────────────────────────────
            if mode == ReportMode.COMPLETE:
                report_html, appendix_html = html_result
                self.report_progress(85, "Generating report PDF…")
                self._generator.generate_pdf(report_html, self._report_path)
                result["report_path"] = str(self._report_path)
                self.raise_if_cancelled()

                self.report_progress(92, "Generating appendix PDF…")
                appendix_result = self._generator.generate_appendix_pdf(
                    appendix_html,
                    self._appendix_path,
                    plan=appendix_plan,
                    fallback_html_content=appendix_fallback_html,
                    audit_start_cb=self._audit_start_external_invocation,
                    audit_finish_cb=self._audit_finish_external_invocation,
                )
                result["appendix_path"] = str(self._appendix_path)
                result["appendix_renderer"] = appendix_result.renderer
                result["appendix_note"] = appendix_result.note

            elif mode == ReportMode.REPORT_ONLY:
                self.report_progress(85, "Generating report PDF…")
                self._generator.generate_pdf(html_result, self._report_path)
                result["report_path"] = str(self._report_path)

            else:  # APPENDIX_ONLY
                self.report_progress(85, "Generating appendix PDF…")
                appendix_result = self._generator.generate_appendix_pdf(
                    html_result,
                    self._appendix_path,
                    plan=appendix_plan,
                    fallback_html_content=appendix_fallback_html,
                    audit_start_cb=self._audit_start_external_invocation,
                    audit_finish_cb=self._audit_finish_external_invocation,
                )
                result["appendix_path"] = str(self._appendix_path)
                result["appendix_renderer"] = appendix_result.renderer
                result["appendix_note"] = appendix_result.note
        finally:
            builder.close_owned_db_connection()
            if self._audit_conn is not None:
                self._audit_conn.close()
                self._audit_conn = None

        self.report_progress(100, "Done")
        return result
