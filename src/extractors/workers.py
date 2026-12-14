"""
Qt worker threads for extraction and ingestion.
"""

from PySide6.QtCore import QObject, Signal, QThread
from pathlib import Path
from typing import Dict, Any, Optional, Tuple, TYPE_CHECKING
import traceback
import inspect
import time

from core.logging import get_logger, one_line

from .base import BaseExtractor
from ._shared.ingestion_frame import as_ingestion_result
from ._shared.output_reuse import last_run_status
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


def extraction_status(success: bool, output_dir: Path, *, cancelled: bool = False) -> str:
    """
    The ``status`` of an extraction's process_log row (#168): ``cancelled``
    when the run was cancelled or its manifest says so (some extractors
    write a cancelled manifest and still return True), ``error`` when it
    failed or its manifest says ``error``, ``partial`` when the manifest
    says so, else ``success``.
    """
    if cancelled:
        return "cancelled"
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
    success: bool, output_dir: Path, callbacks, *, cancelled: bool = False
) -> Tuple[str, Optional[str]]:
    """
    The ``status`` of an extraction's process_log row and the reason for
    its ``stderr`` (None for ``success`` and ``partial``), #168.
    """
    status = extraction_status(success, output_dir, cancelled=cancelled)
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
        finished(bool): success
        error(str): error message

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

            # Log extraction result with timing; the count and the status
            # are those of this run (#168)
            elapsed = time.time() - start_time
            status, reason = extraction_outcome(
                success, self.output_dir, self.callbacks, cancelled=self.callbacks.is_cancelled()
            )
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
            error_msg = f"{type(e).__name__}: {e}\n{traceback.format_exc()}"

            # Log extraction failure
            elapsed = time.time() - start_time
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

            self.error.emit(error_msg)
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
            ``IngestionResult`` (status, records, reason; also the dict of
            the extractor's own counts)
        error(str): the worker itself failed (no result); ``finished`` is
            not emitted then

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
                # not from its truth value as a dict.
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
            error_msg = f"{type(e).__name__}: {e}\n{traceback.format_exc()}"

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
                        status="error",
                        reason=f"{type(e).__name__}: {e}",
                    )
                except Exception as log_e:
                    logger.warning(f"Failed to log ingestion error: {log_e}")

            self.error.emit(error_msg)

    def cancel(self):
        """Request cancellation."""
        self.callbacks.cancel()
