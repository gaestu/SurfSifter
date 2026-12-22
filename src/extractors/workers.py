"""
Qt worker threads for extraction and ingestion.
"""

from PySide6.QtCore import QObject, Signal, QThread
from datetime import datetime
from pathlib import Path
from typing import Callable, Dict, Any, Optional, Tuple, TYPE_CHECKING
import inspect
import time

from core.ingestion_status import IngestionStatus
from core.logging import get_logger, one_line

from .base import BaseExtractor
from ._shared.ingestion_frame import as_ingestion_result
# output_reuse.mark_run_cancelled is looked up when it is called (a test
# replaces it there)
from ._shared import output_reuse
from ._shared.output_reuse import last_run_status
from ._shared.run_check import error_text
from ._shared.run_id import new_run_id

if TYPE_CHECKING:
    from core.audit_logging import EvidenceLogger


def extraction_records(evidence_id: Optional[int], extractor_name: str, run_id: str) -> Optional[int]:
    """
    The ``records_extracted`` of an extraction's process_log row (#168):
    the total of ``discovered`` in the statistics of this run, None when
    the extractor reported none (or the statistics are not running).
    """
    if evidence_id is None:
        return None
    try:
        from core.statistics_collector import StatisticsCollector

        stats = StatisticsCollector.instance()
        return stats.discovered_total(evidence_id, extractor_name, run_id) if stats else None
    except Exception:
        get_logger(__name__).warning(
            "Could not read the statistics of %s for its process_log row", extractor_name,
            exc_info=True,
        )
        return None


def extraction_status(success: bool, output_dir: Path) -> str:
    """
    The ``status`` of an extraction's process_log row (#168): ``cancelled``
    when its manifest says so (some extractors write a cancelled manifest
    and still return True; a run that Cancel reached is recorded by the
    workers themselves, #177, #190), ``error`` when it failed or its
    manifest says ``error``, ``partial`` when the manifest says so, else
    ``success``.
    """
    try:
        manifest_status = last_run_status(output_dir)
    except Exception:
        manifest_status = None
    if manifest_status == "cancelled":
        return "cancelled"
    if not success or manifest_status == "error":
        return "error"
    return "partial" if manifest_status == "partial" else "success"


def extraction_outcome(
    success: bool, output_dir: Path, callbacks
) -> Tuple[str, Optional[str]]:
    """
    The ``status`` of an extraction's process_log row and the reason for
    its ``stderr`` (None for ``success`` and ``partial``), #168.
    """
    status = extraction_status(success, output_dir)
    if status in ("success", "partial"):
        return status, None
    if status == "cancelled":
        return status, "The extraction was cancelled"
    reported = callbacks.reported_error() if callbacks is not None else None
    if reported:
        return status, reported
    if not success:
        return status, "The extraction returned failure"
    return status, "The manifest of the run says error"


# Said of a cancelled run whose manifest says ``cancelled`` (#177, #190)
OUTPUT_MARKED_TEXT = "its output is not reused or ingested"

# Said of a cancelled run whose manifest could not be made to say
# ``cancelled`` (#177, #190)
OUTPUT_UNMARKED_TEXT = (
    "its output could not be marked as cancelled and may be reused or ingested "
    "by a later run as if it were complete"
)


def record_cancelled_output(
    output_dir: Path,
    *,
    extractor_name: str,
    run_id: str,
    evidence_id: Optional[int],
    started_at: datetime,
    log: Callable[[str, str], None],
    error: Optional[str] = None,
    own_manifest_only: bool = False,
) -> Optional[str]:
    """
    Record the output of an extraction that Cancel reached while it ran
    (#177, #190): the run from an extractor's own button and **Run All**
    record a cancel the same way.

    - The manifest of the run says ``cancelled`` (``mark_run_cancelled``):
      its output is neither reused nor ingested, also when the extractor did
      not see the cancel and wrote another status, or wrote no manifest.
      ``log(text, level)`` gets a line for the evidence log that says what
      was done to the manifest, and one when ``error`` (the error the
      extractor ended with after the cancel) was added to its notes.
    - A statistics run that this extraction started (at or after
      ``started_at``) is recorded as ``cancelled``
      (``StatisticsCollector.cancel_extraction``).

    ``own_manifest_only``: the folder was not emptied before the run (the
    run from an extractor's own button), so the last manifest in it can be
    that of an earlier run. Such a manifest (another ``run_id``) is left as
    it is: it is the record of that run, not of this one. The output then
    counts as not marked, and ``log`` says why.

    Returns None when the manifest says ``cancelled``. When it could not be
    marked, the text that says so (already given to ``log``: with the level
    ``error`` and the traceback in processing.log for a failed write, with
    ``warning`` for the manifest of another run).
    """
    logger = get_logger(__name__)
    unmarked: Optional[str] = None
    try:
        mark = output_reuse.mark_run_cancelled(
            output_dir,
            "The run was cancelled while this extraction ran",
            extractor_name=extractor_name,
            run_id=run_id,
            error=error,
            expected_run_id=run_id if own_manifest_only else None,
        )
    except Exception as e:
        logger.warning(
            "Could not mark the output of %s as cancelled: %s", extractor_name, e, exc_info=True
        )
        unmarked = (
            f"The output of the cancelled run could not be marked as cancelled ({e}): "
            "it may be reused or ingested by a later run as if it were complete"
        )
        log(unmarked, "error")
    else:
        if mark.action == "other_run":
            unmarked = (
                "The cancelled run wrote no manifest of its own; the manifest of an earlier "
                f"run in the output folder (status {mark.written_status!r}) was left as it is, "
                "so the output folder is not marked as cancelled"
            )
            log(unmarked, "warning")
        elif mark.action == "rewritten":
            log(
                "The manifest of the cancelled run now says 'cancelled' "
                f"(status written by the extractor: {mark.written_status!r})",
                "warning",
            )
        elif mark.action == "replaced_unreadable":
            log(
                "The manifest of the cancelled run could not be read; it was kept as "
                f"{mark.unreadable_copy.name} and a manifest that says 'cancelled' "
                "was written in its place",
                "warning",
            )
        elif mark.action == "written":
            log(
                "The cancelled run left no manifest.json; a manifest.json that says "
                "'cancelled' was written to the output folder",
                "info",
            )
        if error and mark.action != "other_run":
            log("The error was added to the notes of the manifest of the cancelled run", "info")

    if evidence_id is not None:
        try:
            from core.statistics_collector import StatisticsCollector

            stats = StatisticsCollector.instance()
            run_stats = stats.get_stats(evidence_id, extractor_name) if stats else None
            if (
                run_stats is not None
                and run_stats.started_at is not None
                and run_stats.started_at >= started_at
            ):
                # Only a statistics run this extraction started
                stats.cancel_extraction(evidence_id, extractor_name)
        except Exception as e:
            logger.warning("Could not record the statistics of %s as cancelled: %s", extractor_name, e)
    return unmarked


def ingestion_run_id(extractor: BaseExtractor, output_dir: Path, fallback: Optional[str] = None) -> str:
    """
    The run id of an ingestion of ``output_dir`` by ``extractor`` (#168):
    the run id of the output (``extractor.output_run_id``, by default that
    of the last run's manifest), else ``fallback`` (the id of the
    extraction that wrote the output, when the caller knows it), else a
    new one.
    """
    try:
        run_id = extractor.output_run_id(output_dir)
    except Exception:
        get_logger(__name__).warning(
            "Could not read the run id of the output of %s", extractor.metadata.name, exc_info=True
        )
        run_id = None
    return run_id or fallback or new_run_id()


class WorkerCallbacks(QObject):
    """
    Qt-compatible callbacks that emit signals AND write to EvidenceLogger.

    Implements ExtractorCallbacks protocol via Qt signals.
    Integration point: on_log/on_step write to persistent log FIRST,
    then emit UI signals.

    Signals:
        progress(int, int, str): current, total, message
        log_message(str, str): message, level
        error(str, str): error, details
        step(str): step_name

    Usage:
        callbacks = WorkerCallbacks()
        callbacks.progress.connect(progress_bar.setValue)
        callbacks.log_message.connect(log_widget.append)

        extractor.run_extraction(..., callbacks=callbacks)
    """

    progress = Signal(int, int, str)  # current, total, message
    log_message = Signal(str, str)    # message, level
    error = Signal(str, str)          # error, details
    step = Signal(str)                # step_name

    def __init__(
        self,
        parent=None,
        evidence_logger: Optional["EvidenceLogger"] = None,
        extractor_name: str = "unknown"
    ):
        super().__init__(parent)
        self._cancelled = False
        self._evidence_logger = evidence_logger
        self._extractor_name = extractor_name
        # Errors reported with on_error, for the message of a failed run
        # (reported_error). Kept here, not in a slot of the error signal: a
        # signal emitted in another thread is queued and can come too late.
        self._errors_reported = 0
        self._last_error = ""

    def on_progress(self, current: int, total: int, message: str = ""):
        """Emit progress signal."""
        self.progress.emit(current, total, message)

    def on_log(self, message: str, level: str = "info"):
        """Emit log message signal AND write to persistent log."""
        # Write to file/DB first (persistent); the evidence log makes one
        # line of every record itself
        if self._evidence_logger:
            self._evidence_logger.log_message(message, level, self._extractor_name)
        # Then emit UI signal. A message of an extractor is one line in the
        # log boxes too: it can hold a name or a text from the evidence. Not
        # cut here: the box, or the log it is written to next, cuts it once.
        self.log_message.emit(one_line(message, limit=None), level)

    def on_error(self, error: str, details: str = ""):
        """Emit error signal AND write to persistent log."""
        text = f"{error}: {details}" if details else error
        self._errors_reported += 1
        self._last_error = text
        # Write to file/DB first (persistent)
        if self._evidence_logger:
            self._evidence_logger.log_error(self._extractor_name, text)
        self.error.emit(error, details)

    def reported_error(self) -> str:
        """
        The error last reported with ``on_error`` (``error: details``), for
        the message of a run that failed; "" when none was reported. When
        more were reported, it says how many: all of them are in the log.
        """
        if self._errors_reported > 1:
            return f"{self._last_error} (last of {self._errors_reported} errors)"
        return self._last_error

    def has_reported(self, text: str) -> bool:
        """Whether the error last reported with ``on_error`` holds ``text``."""
        return bool(text) and text in self._last_error

    def on_step(self, step_name: str):
        """Emit step signal AND write to persistent log."""
        if self._evidence_logger:
            self._evidence_logger.log_step(step_name, self._extractor_name)
        self.step.emit(step_name)

    def is_cancelled(self) -> bool:
        """Check if cancelled."""
        return self._cancelled

    def cancel(self):
        """Mark as cancelled."""
        self._cancelled = True

    def set_extractor_name(self, name: str):
        """Update the extractor name for logging context."""
        self._extractor_name = name


class ExtractionWorker(QThread):
    """
    Worker thread for extraction phase.

    Runs extractor.run_extraction() in background thread and reports results.

    Signals:
        finished(bool): success; False for a run that Cancel reached
        error(str): ``<Type>: <text>`` on one line (not for an error after a
            cancel); the traceback is in processing.log

    A run that Cancel reached is recorded as cancelled, whatever the
    extractor returned (#190), as **Run All** does: the process_log row says
    ``cancelled``, its manifest says ``cancelled`` and a statistics run it
    started is ``cancelled``
    (``record_cancelled_output``). ``ended_cancelled`` is True then, and
    ``output_unmarked`` when the manifest could not be marked; both are set
    before ``finished`` is emitted.

    Usage:
        worker = ExtractionWorker(extractor, evidence_fs, output_dir, config)
        worker.callbacks.progress.connect(lambda c, t, m: progress_bar.setValue(c/t*100))
        worker.finished.connect(on_extraction_finished)
        worker.start()
    """

    finished = Signal(bool)  # success
    error = Signal(str)      # error message

    def __init__(
        self,
        extractor: BaseExtractor,
        evidence_fs,
        output_dir: Path,
        config: Dict[str, Any],
        db_manager=None,
        evidence_id: int = None,
        evidence_label: str = None,
        evidence_source_path=None,
        evidence_logger: Optional["EvidenceLogger"] = None,
        parent=None
    ):
        """
        Initialize extraction worker.

        Args:
            extractor: Extractor module to run
            evidence_fs: Evidence filesystem (pytsk3, mounted, etc.) - may be None
            output_dir: Where to write output files
            config: Configuration dict from config widget
            db_manager: DatabaseManager instance for creating thread-local connections
            evidence_id: Evidence ID
            evidence_label: Evidence label
            evidence_source_path: Path to evidence source (E01/EWF file)
            evidence_logger: EvidenceLogger for persistent logging
            parent: Parent QObject
        """
        super().__init__(parent)
        self.extractor = extractor
        self.evidence_fs = evidence_fs
        self.output_dir = output_dir
        self.config = config
        self.db_manager = db_manager
        self.evidence_id = evidence_id
        self.evidence_label = evidence_label
        self.evidence_source_path = evidence_source_path
        self._evidence_logger = evidence_logger
        self.callbacks = WorkerCallbacks(
            evidence_logger=evidence_logger,
            extractor_name=extractor.metadata.name if extractor and extractor.metadata else "unknown"
        )
        # How the run ended after a cancel (#190); set before finished
        self.ended_cancelled = False
        self.output_unmarked = False

    def run(self):
        """Run extraction in background thread."""
        logger = get_logger(__name__)
        logger.info(f"ExtractionWorker.run() started for {self.extractor.metadata.name}")

        # Ensure config includes evidence_id and evidence_label for statistics tracking
        # Make a copy to avoid modifying the original
        config = dict(self.config)
        if self.evidence_id is not None:
            config.setdefault("evidence_id", self.evidence_id)
        if self.evidence_label:
            config.setdefault("evidence_label", self.evidence_label)
        if self.db_manager:
            # Some extractors (file_list) need db_manager to open their own connections
            config.setdefault("db_manager", self.db_manager)

        # The run id of this extractor run (#168): the process_log row, the
        # manifest, the rows and the statistics carry it
        run_id = new_run_id()
        config["run_id"] = run_id
        process_log_id = None
        start_time = time.time()
        # When the extractor was started; None while it was not (#190)
        started_at = None

        if self._evidence_logger:
            try:
                process_log_id = self._evidence_logger.log_extraction_start(
                    extractor=self.extractor.metadata.name,
                    run_id=run_id,
                    config=config
                )
            except Exception as e:
                logger.warning(f"Failed to log extraction start: {e}")

        try:
            # Call extractor's run_extraction with appropriate parameters
            # Different extractors need different parameters:
            # - evidence_source_path: Path-based extractors (bulk_extractor)
            # - evidence_fs: Filesystem-based extractors (browser_history, cache, etc.)

            import inspect
            sig = inspect.signature(self.extractor.run_extraction)
            params = list(sig.parameters.keys())

            logger.info(f"Extractor {self.extractor.metadata.name} parameters: {params}")

            # Determine extractor type by its parameters
            if 'evidence_source_path' in params:
                # Path-based extractor (bulk_extractor - works directly with E01 files)
                logger.info(f"Calling {self.extractor.metadata.name}.run_extraction with evidence_source_path")
                started_at = datetime.now()
                success = self.extractor.run_extraction(
                    self.evidence_source_path,
                    self.output_dir,
                    config,
                    self.callbacks
                )

            else:
                # Filesystem-based extractor (browser_history, cache parsers, etc.)
                # Create thread-local evidence_conn for multi-partition file_list queries
                evidence_conn = None
                if self.db_manager and self.evidence_id and self.evidence_label:
                    try:
                        evidence_conn = self.db_manager.get_evidence_conn(
                            self.evidence_id,
                            self.evidence_label
                        )
                        config["evidence_conn"] = evidence_conn
                        logger.info(f"Added evidence_conn to config for {self.extractor.metadata.name}")
                    except Exception as e:
                        logger.warning(f"Failed to create evidence_conn for config: {e}")

                try:
                    logger.info(f"Calling {self.extractor.metadata.name}.run_extraction with evidence_fs")
                    started_at = datetime.now()
                    success = self.extractor.run_extraction(
                        self.evidence_fs,
                        self.output_dir,
                        config,
                        self.callbacks
                    )
                finally:
                    # Close thread-local connection if created
                    if evidence_conn is not None:
                        try:
                            evidence_conn.close()
                        except Exception:
                            pass

            logger.info(f"Extractor {self.extractor.metadata.name} returned: {success}")

            elapsed = time.time() - start_time
            if self.callbacks.is_cancelled():
                # Whatever the extractor returned: Cancel reached it while it ran
                self._end_cancelled(run_id, process_log_id, elapsed, started_at)
                return

            # Log extraction result with timing; the count and the status
            # are those of this run (#168)
            status, reason = extraction_outcome(success, self.output_dir, self.callbacks)
            if self._evidence_logger:
                try:
                    self._evidence_logger.log_extraction_result(
                        extractor=self.extractor.metadata.name,
                        run_id=run_id,
                        records=extraction_records(
                            self.evidence_id, self.extractor.metadata.name, run_id
                        ),
                        errors=0 if status in ("success", "partial") else 1,
                        elapsed_sec=elapsed,
                        process_log_id=process_log_id,
                        status=status,
                        reason=reason,
                    )
                except Exception as e:
                    logger.warning(f"Failed to log extraction result: {e}")

            self.finished.emit(success)
        except Exception as e:
            elapsed = time.time() - start_time
            if started_at is not None and self.callbacks.is_cancelled():
                # An extractor that ends with an error after a cancel: still
                # cancelled; the error goes to processing.log here (with the
                # traceback) and through _end_cancelled to the evidence log,
                # the process_log row and the manifest
                logger.warning(
                    "Extraction of %s ended with an error after the cancel: %s",
                    self.extractor.metadata.name, e, exc_info=True,
                )
                self._end_cancelled(
                    run_id, process_log_id, elapsed, started_at, error=str(e) or type(e).__name__,
                )
                return

            logger.error(
                "Extraction of %s (evidence %s) failed",
                self.extractor.metadata.name, self.evidence_id, exc_info=True,
            )

            # Log extraction failure
            if self._evidence_logger:
                try:
                    self._evidence_logger.log_extraction_result(
                        extractor=self.extractor.metadata.name,
                        run_id=run_id,
                        records=extraction_records(
                            self.evidence_id, self.extractor.metadata.name, run_id
                        ),
                        errors=1,
                        elapsed_sec=elapsed,
                        process_log_id=process_log_id,
                        status="error",
                        reason=f"{type(e).__name__}: {e}",
                    )
                except Exception as log_e:
                    logger.warning(f"Failed to log extraction error: {log_e}")

            self.error.emit(error_text(e))
            self.finished.emit(False)

    def _end_cancelled(
        self,
        run_id: str,
        process_log_id: Optional[int],
        elapsed: float,
        started_at: datetime,
        error: Optional[str] = None,
    ) -> None:
        """
        Record a run that Cancel reached and emit ``finished(False)`` (#190).

        The process_log row gets the status ``cancelled`` (exit code 1; in
        ``stderr`` the ``error`` the extractor ended with after the cancel,
        else "The extraction was cancelled", as since #168).
        Its output is marked with ``record_cancelled_output`` (``started_at``:
        when the extractor was started); the lines about it go to the
        evidence log and the log of the run.
        """
        logger = get_logger(__name__)
        name = self.extractor.metadata.name
        if error:
            self.callbacks.on_log(f"Extraction ended with an error after the cancel: {error}", "warning")
        if self._evidence_logger:
            try:
                self._evidence_logger.log_extraction_result(
                    extractor=name,
                    run_id=run_id,
                    records=extraction_records(self.evidence_id, name, run_id),
                    errors=1,
                    elapsed_sec=elapsed,
                    process_log_id=process_log_id,
                    status="cancelled",
                    reason=error or "The extraction was cancelled",
                )
            except Exception as e:
                logger.warning("Failed to log the cancelled extraction of %s: %s", name, e)
        unmarked = record_cancelled_output(
            self.output_dir,
            extractor_name=name,
            run_id=run_id,
            evidence_id=self.evidence_id,
            started_at=started_at,
            log=self.callbacks.on_log,
            error=error,
            # The tab does not always empty the folder before a run
            own_manifest_only=True,
        )
        self.output_unmarked = unmarked is not None
        self.ended_cancelled = True
        self.finished.emit(False)

    def cancel(self):
        """Request cancellation."""
        self.callbacks.cancel()


class IngestionWorker(QThread):
    """
    Worker thread for ingestion phase.

    Runs extractor.run_ingestion() in background thread and reports results.

    Signals:
        finished(bool, object): whether the ingestion was kept, and its
            ``IngestionResult`` (status, records, reason, and in
            ``counts`` the extractor's own counts)
        error(str): the worker itself failed (no result), as ``<Type>:
            <text>`` on one line; the traceback is in processing.log.
            ``finished`` is not emitted then

    Usage:
        worker = IngestionWorker(extractor, output_dir, db_manager, evidence_id, evidence_label, config)
        worker.callbacks.progress.connect(lambda c, t, m: progress_bar.setValue(c/t*100))
        worker.finished.connect(on_ingestion_finished)
        worker.start()
    """

    finished = Signal(bool, object)  # kept, IngestionResult
    error = Signal(str)              # error message of the worker itself

    def __init__(
        self,
        extractor: BaseExtractor,
        output_dir: Path,
        db_manager,
        evidence_id: int,
        evidence_label: str,
        config: Dict[str, Any],
        evidence_logger: Optional["EvidenceLogger"] = None,
        parent=None
    ):
        """
        Initialize ingestion worker.

        Args:
            extractor: Extractor module to run
            output_dir: Where output files are
            db_manager: DatabaseManager for creating thread-local connections
            evidence_id: Evidence ID
            evidence_label: Evidence label
            config: Configuration dict (which artifacts to ingest, etc.)
            evidence_logger: EvidenceLogger for persistent logging
            parent: Parent QObject
        """
        super().__init__(parent)
        self.extractor = extractor
        self.output_dir = output_dir
        self.db_manager = db_manager
        self.evidence_id = evidence_id
        self.evidence_label = evidence_label
        self.config = config
        self._evidence_logger = evidence_logger
        self.callbacks = WorkerCallbacks(
            evidence_logger=evidence_logger,
            extractor_name=extractor.metadata.name if extractor and extractor.metadata else "unknown"
        )

    def run(self):
        """Run ingestion in background thread."""
        logger = get_logger(__name__)

        # Ensure config includes evidence_id and evidence_label for statistics tracking
        # Make a copy to avoid modifying the original
        config = dict(self.config)
        if self.evidence_id is not None:
            config.setdefault("evidence_id", self.evidence_id)
        if self.evidence_label:
            config.setdefault("evidence_label", self.evidence_label)

        # The ingestion belongs to the run whose output it reads (#168): its
        # row and its rows take the run id of that output's manifest
        run_id = ingestion_run_id(self.extractor, self.output_dir)
        config["run_id"] = run_id
        process_log_id = None
        start_time = time.time()

        if self._evidence_logger:
            try:
                process_log_id = self._evidence_logger.log_extraction_start(
                    extractor=f"{self.extractor.metadata.name}:ingest",
                    run_id=run_id,
                    config=config
                )
            except Exception as e:
                logger.warning(f"Failed to log ingestion start: {e}")

        try:
            # Create thread-local database connection
            evidence_conn = self.db_manager.get_evidence_conn(
                self.evidence_id,
                self.evidence_label
            )

            try:
                result = self.extractor.run_ingestion(
                    self.output_dir,
                    evidence_conn,
                    self.evidence_id,
                    config,
                    self.callbacks
                )
                # Status, counts and reason come from the result (#155),
                # not from what the extractor's own code returned.
                result = as_ingestion_result(result)
                elapsed = time.time() - start_time
                if self._evidence_logger:
                    try:
                        self._evidence_logger.log_ingestion_complete(
                            extractor=f"{self.extractor.metadata.name}:ingest",
                            run_id=run_id,
                            records_ingested=result.records if result.ok else 0,
                            errors=0 if result.ok else 1,
                            elapsed_sec=elapsed,
                            process_log_id=process_log_id,
                            status=result.status,
                            reason=result.stored_reason(),
                        )
                    except Exception as e:
                        logger.warning(f"Failed to log ingestion result: {e}")

                self.finished.emit(result.ok, result)
            finally:
                # Close thread-local connection
                evidence_conn.close()
        except Exception as e:
            # A failure of the worker itself (no connection, for example);
            # an error of the extractor ends in the result above.
            logger.error(
                "Ingestion of %s (evidence %s) failed in its worker",
                self.extractor.metadata.name, self.evidence_id, exc_info=True,
            )

            elapsed = time.time() - start_time
            if self._evidence_logger:
                try:
                    self._evidence_logger.log_ingestion_complete(
                        extractor=f"{self.extractor.metadata.name}:ingest",
                        run_id=run_id,
                        records_ingested=0,
                        errors=1,
                        elapsed_sec=elapsed,
                        process_log_id=process_log_id,
                        status=IngestionStatus.ERROR,
                        reason=f"{type(e).__name__}: {e}",
                    )
                except Exception as log_e:
                    logger.warning(f"Failed to log ingestion error: {log_e}")

            self.error.emit(error_text(e))

    def cancel(self):
        """Request cancellation."""
        self.callbacks.cancel()
