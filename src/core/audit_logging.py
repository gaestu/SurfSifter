"""
Forensic audit logging system with three-layer architecture.

Provides:
- AuditLogger: Main interface for logging operations
- CaseLogger: Case-level logging (file + database)
- EvidenceLogger: Evidence-level logging (file + database process_log)
- ExtractorLoggerAdapter: Safe logging with default extractor field
- Log files that start a new file at a size and keep every file
  (core.logging.KeepAllRotatingFileHandler)

Key Design:
- propagate=False on case/evidence loggers to prevent duplicate writes to global log
- ExtractorLoggerAdapter provides default 'extractor' field to avoid KeyError
- EvidenceLogger writes to BOTH file AND process_log table
- WorkerCallbacks routes through EvidenceLogger for persistence

Version:
"""

from __future__ import annotations

import json
import logging
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from .ingestion_status import IngestionStatus
from .logging import KeepAllRotatingFileHandler, OneLineFormatter, get_logger

LOGGER = get_logger("core.audit_logging")

# The logger of the case that is open in this process, for code that has no
# reference to the AuditLogger of the main window (a dialog opened from a
# tab). Set by AuditLogger.set_case and taken back by AuditLogger.close.
_open_case_logger: Optional["CaseLogger"] = None


def open_case_logger() -> Optional["CaseLogger"]:
    """Return the audit logger of the open case, or None when no case is open.

    It is the ``CaseLogger`` that ``AuditLogger.set_case`` made last; after
    ``AuditLogger.close`` of that logger there is none.
    """
    return _open_case_logger


def sandbox_url_opened_record(
    url: str,
    method: str,
    browser: str,
    evidence_id: Optional[int],
    firejail_path: Optional[str] = None,
    firefox_system_trust: Optional[str] = None,
) -> tuple:
    """The line of an address opened from the case, and its values (issue #207).

    Returns ``(message, args, details)``: the format and its arguments for a
    logger, and the values for ``details_json``. ``processing.log`` and the
    audit log of the case get the same line from here. The address comes
    last: it is text of the evidence and can be long, and a line over the
    limit of the formatter is cut at its end, not in the other values.
    """
    msg = "Sandbox URL open: method=%s, browser=%s, evidence_id=%s"
    args: List[Any] = [method, browser, evidence_id]
    details: Dict[str, Any] = {"url": url, "method": method, "browser": browser}
    if firejail_path:
        msg += ", firejail=%s"
        args.append(firejail_path)
        details["firejail"] = firejail_path
    if firefox_system_trust is not None:
        msg += ", firefox_system_trust=%s"
        args.append(firefox_system_trust)
        details["firefox_system_trust"] = firefox_system_trust
    msg += ", url=%s"
    args.append(url)
    return msg, args, details


class ExtractorLoggerAdapter(logging.LoggerAdapter):
    """
    LoggerAdapter that provides default 'extractor' field.

    Prevents KeyError when formatter uses %(extractor)s but caller
    doesn't provide extra={'extractor': ...}.

    Usage:
        logger = ExtractorLoggerAdapter(base_logger, {"extractor": "unknown"})
        logger.info("message")  # Uses default extractor
        logger.info("message", extra={"extractor": "browser_history"})  # Override
    """

    def process(self, msg: str, kwargs: Dict[str, Any]) -> tuple:
        # Merge default extra with any provided extra
        extra = self.extra.copy()
        if "extra" in kwargs:
            extra.update(kwargs["extra"])
        kwargs["extra"] = extra
        return msg, kwargs


class EvidenceRemovedError(RuntimeError):
    """The log of an evidence that was removed from the case is not opened again."""


def evidence_log_files(case_path: Path, evidence_id: int) -> List[Path]:
    """
    The log files of an evidence: ``logs/evidence_<id>.log`` and the full
    files kept beside it (``evidence_<id>.log.1``, ``.2``, ...), the oldest
    first and the current file last. Only files that exist.
    """
    logs_dir = case_path / "logs"
    name = f"evidence_{evidence_id}.log"
    prefix = name + "."
    numbered = []
    if logs_dir.is_dir():
        for path in logs_dir.iterdir():
            ending = path.name[len(prefix):]
            if path.name.startswith(prefix) and ending.isascii() and ending.isdecimal() and path.is_file():
                numbered.append((int(ending), path))
    files = [path for _number, path in sorted(numbered)]
    if (logs_dir / name).is_file():
        files.append(logs_dir / name)
    return files


def removal_failure_text(
    step: str, error: BaseException, evidence_folder: Optional[str], folder_deleted: bool
) -> str:
    """
    What a failed removal of an evidence had done, for the evidence log and
    the case audit log: the text after "Removal of ... failed ".

    Args:
        step: ``"folder"`` (deleting the evidence folder failed) or
            ``"record"`` (deleting the row in the case database failed)
        error: The error
        evidence_folder: The folder, relative to the case folder; None if the
            name of the evidence gives no folder name
        folder_deleted: For ``"record"``: True if the folder was deleted
            before, False if it was not there
    """
    failure = f"({type(error).__name__}: {error})"
    if step == "folder":
        return (
            f"while deleting its folder in the case {failure}. "
            f"Part of the folder {evidence_folder} may be deleted; the evidence is still in the case."
        )
    head = f"while deleting its record in the case database {failure}. "
    if evidence_folder is None:
        return head + "It has no evidence folder; the evidence is still in the case."
    if folder_deleted:
        return head + f"Its folder {evidence_folder} was deleted; the evidence is still in the case without it."
    return head + f"Its folder {evidence_folder} was not there; the evidence is still in the case."


class AuditLogger:
    """
    Central audit logging coordinator.

    Manages case and evidence loggers with proper lifecycle.
    Initialized once at app startup, updated when case opens.
    """

    def __init__(self, logging_config: Optional[Dict[str, Any]] = None):
        """
        Initialize audit logger.

        Args:
            logging_config: Optional config dict from AppConfig.logging
                Keys: case_log_max_mb, evidence_log_max_mb (the size at
                which a new log file is started; every file is kept)
        """
        self.config = logging_config or {}
        self.case_path: Optional[Path] = None
        self._case_logger: Optional[CaseLogger] = None
        self._evidence_loggers: Dict[int, EvidenceLogger] = {}
        # Evidences removed from the open case: their logs are ended
        self._removed_evidence_ids: set[int] = set()

    def set_case(self, case_path: Path, case_number: str, case_db_path: Path) -> CaseLogger:
        """
        Initialize case-level logging when case is opened.

        Creates logs/ subdirectory in case folder.
        Logs case open event.

        Args:
            case_path: Path to case folder
            case_number: Case identifier for logger name
            case_db_path: Path to case database for audit log table writes

        Returns:
            CaseLogger instance
        """
        # Close existing loggers if switching cases
        self.close()

        self.case_path = case_path

        # Ensure logs/ directory exists
        logs_dir = case_path / "logs"
        logs_dir.mkdir(exist_ok=True)

        self._case_logger = CaseLogger(
            case_path,
            case_number,
            case_db_path,
            max_bytes=self.config.get("case_log_max_mb", 50) * 1024 * 1024,
        )
        self._case_logger.log_case_opened()
        global _open_case_logger
        _open_case_logger = self._case_logger
        return self._case_logger

    @property
    def case_logger(self) -> Optional[CaseLogger]:
        """Get current case logger (may be None if no case open)."""
        return self._case_logger

    def get_evidence_logger(self, evidence_id: int, evidence_db_path: Path) -> EvidenceLogger:
        """
        Get or create evidence-level logger.

        Args:
            evidence_id: Evidence ID
            evidence_db_path: Path to evidence database for process_log writes

        Returns:
            EvidenceLogger instance (cached per evidence_id)

        Raises:
            EvidenceRemovedError: The evidence was removed from the case
                (``end_removed_evidence_log``). Its log ends with the line
                of the removal and is not opened again; an evidence id is
                not given out again, so nothing else writes to that file.
        """
        if self.case_path is None:
            raise RuntimeError("Cannot create evidence logger without case")

        if evidence_id in self._removed_evidence_ids:
            raise EvidenceRemovedError(
                f"Evidence id={evidence_id} was removed from the case; its log is closed"
            )

        if evidence_id not in self._evidence_loggers:
            self._evidence_loggers[evidence_id] = EvidenceLogger(
                self.case_path,
                evidence_id,
                evidence_db_path,
                max_bytes=self.config.get("evidence_log_max_mb", 100) * 1024 * 1024,
            )
        return self._evidence_loggers[evidence_id]

    def end_removed_evidence_log(
        self,
        evidence_id: int,
        label: str,
        source_path: Optional[str],
        evidence_folder: Optional[str],
        folder_deleted: bool,
    ) -> List[Path]:
        """
        End the log of an evidence that was removed from the case.

        Writes the last line of ``logs/evidence_<id>.log`` (the evidence was
        removed), closes the file and keeps it with the full files beside
        it. From here on ``get_evidence_logger`` refuses the id, so nothing
        in this session opens the file again; an ``EvidenceLogger`` that a
        worker still holds writes nothing more to it. Call it after the
        removal is done.

        Args:
            evidence_id: Id of the removed evidence
            label: Its name
            source_path: Its image or folder, None if not known
            evidence_folder: Its folder, relative to the case folder
                (``evidences/<name>``); None if its name gives no folder name
            folder_deleted: True if the folder was deleted, False if it was
                not there

        Returns:
            The log files of the evidence, the oldest first (they stay)

        Raises:
            OSError: The last line could not be written (a full disk, a
                read-only log file, no log file yet in a ``logs`` folder that
                cannot be written to); the file is closed and the id is
                refused all the same
        """
        if self.case_path is None:
            raise RuntimeError("Cannot end an evidence log without case")
        case_path = self.case_path
        self._removed_evidence_ids.add(evidence_id)
        evidence_logger = self._evidence_loggers.pop(evidence_id, None)
        try:
            if evidence_logger is None:
                # Not opened in this session: the file is opened to append the line
                evidence_logger = EvidenceLogger(
                    case_path,
                    evidence_id,
                    None,
                    max_bytes=self.config.get("evidence_log_max_mb", 100) * 1024 * 1024,
                )
            evidence_logger.log_evidence_removed(label, source_path, evidence_folder, folder_deleted)
        finally:
            if evidence_logger is not None:
                evidence_logger.close()
        return evidence_log_files(case_path, evidence_id)

    def close(self):
        """Close all loggers (call on case close or app shutdown)."""
        if self._case_logger:
            global _open_case_logger
            if _open_case_logger is self._case_logger:
                _open_case_logger = None
            self._case_logger.log_case_closed()
            self._case_logger.close()
            self._case_logger = None

        for logger in self._evidence_loggers.values():
            logger.close()
        self._evidence_loggers.clear()
        self._removed_evidence_ids.clear()
        self.case_path = None


class CaseLogger:
    """
    Case-level audit logging with file + database.

    Writes to:
    - {case_folder}/case_audit.log (a full file is kept as case_audit.log.<n>)
    - case_audit_log table in case database

    Logger has propagate=False to prevent duplicate writes to global log.
    """

    def __init__(
        self,
        case_path: Path,
        case_number: str,
        case_db_path: Path,
        max_bytes: int = 50 * 1024 * 1024,
    ):
        self.case_path = case_path
        self.case_number = case_number
        self.case_db_path = case_db_path
        self.log_path = case_path / "case_audit.log"
        self._logger = self._setup_logger(max_bytes)

    def _setup_logger(self, max_bytes: int) -> logging.Logger:
        # Create unique logger name to avoid conflicts
        logger = logging.getLogger(f"audit.case.{self.case_number}.{id(self)}")
        logger.setLevel(logging.INFO)
        logger.propagate = False  # Prevent duplicate writes to global log
        logger.handlers.clear()

        handler = KeepAllRotatingFileHandler(self.log_path, max_bytes)
        # UTC, and one record on one line whatever text it holds (a name or
        # path chosen for an evidence can hold a line break)
        handler.setFormatter(OneLineFormatter(
            "%(asctime)sZ %(levelname)-5s [case.%(case_number)s] %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S"
        ))
        handler.addFilter(_CaseContextFilter(self.case_number))
        logger.addHandler(handler)
        return logger

    def _write_to_db(
        self,
        level: str,
        category: str,
        action: str,
        target_type: Optional[str] = None,
        target_id: Optional[int] = None,
        details: Optional[dict] = None,
        investigator: Optional[str] = None
    ):
        """Write audit entry to case_audit_log table."""
        try:
            conn = sqlite3.connect(self.case_db_path)
            ts_utc = datetime.now(timezone.utc).isoformat()
            details_json = json.dumps(details) if details else None
            conn.execute(
                """
                INSERT INTO case_audit_log (ts_utc, level, category, action,
                                            target_type, target_id, details_json, investigator)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (ts_utc, level, category, action, target_type, target_id, details_json, investigator)
            )
            conn.commit()
            conn.close()
        except Exception as e:
            # Log DB write failure but don't fail the operation
            self._logger.warning(f"Failed to write to case_audit_log: {e}")

    def log_evidence_added(self, evidence_id: int, label: str, source_path: str, size_bytes: Optional[int] = None):
        size_str = self._format_size(size_bytes) if size_bytes else "unknown"
        msg = (
            f"Evidence added: {label} "
            f"(id={evidence_id}, size={size_str}, path={source_path})"
        )
        self._logger.info(msg)
        self._write_to_db("INFO", "evidence", "added", "evidence", evidence_id,
                          {"label": label, "source_path": source_path, "size_bytes": size_bytes})

    def log_evidence_relinked(
        self,
        evidence_id: int,
        label: str,
        old_source_path: str,
        new_source_path: str,
        summary: str,
        details: Dict[str, Any],
    ):
        """
        Log that an evidence was pointed at its moved image (Relink Image, #41).

        Args:
            evidence_id: Id of the evidence
            label: Its name
            old_source_path: The path it had
            new_source_path: The path of the selected image
            summary: What was compared, on one line
                (``core.ewf_identity.RelinkCheck.summary``)
            details: The comparisons (``RelinkCheck.details``)
        """
        msg = (
            f"Evidence image relinked: {label} (id={evidence_id}, "
            f"from {old_source_path} to {new_source_path}); {summary}"
        )
        self._logger.info(msg)
        self._write_to_db("INFO", "evidence", "relinked", "evidence", evidence_id,
                          {"label": label, "old_source_path": old_source_path,
                           "new_source_path": new_source_path, **details})

    def log_evidence_relink_refused(
        self,
        evidence_id: int,
        label: str,
        source_path: str,
        selected_path: str,
        reason: str,
        summary: str = "",
        details: Optional[Dict[str, Any]] = None,
    ):
        """
        Log that Relink Image did not change the path of an evidence (#41).

        Args:
            evidence_id: Id of the evidence
            label: Its name
            source_path: The path it keeps
            selected_path: The image that was selected
            reason: Why the path was not changed
            summary: What was compared, on one line; empty if the check did
                not get that far
            details: The comparisons, if there are any
        """
        msg = (
            f"Evidence image not relinked: {label} (id={evidence_id}, path {source_path}, "
            f"selected {selected_path}): {reason}"
        )
        if summary:
            msg += f"; {summary}"
        self._logger.warning(msg)
        self._write_to_db("WARNING", "evidence", "relink_refused", "evidence", evidence_id,
                          {"label": label, "source_path": source_path,
                           "selected_path": selected_path, "reason": reason, **(details or {})})

    def log_folder_evidence_options(
        self,
        evidence_id: int,
        label: str,
        folder: str,
        store_file_times: bool,
        writable_when_added: Optional[bool],
        options_stored: bool = True,
        resolved_folder: Optional[str] = None,
    ):
        """
        Log what was chosen and found when a folder was added as evidence.

        Args:
            evidence_id: Id of the evidence
            label: Evidence name
            folder: The folder
            store_file_times: True if the file times of the folder are
                stored in the file list (the user stated that they are the
                original times)
            writable_when_added: True if the folder could be written to,
                False if it is on a read-only file system, None if that is
                not known
            options_stored: False if the options could not be written to
                the evidence database (the file times are then not stored)
            resolved_folder: The folder with every link in its path
                resolved, when that differs from ``folder``
        """
        writable = {True: "yes", False: "no"}.get(writable_when_added, "unknown")
        resolved = ""
        if resolved_folder and resolved_folder != folder:
            resolved = f", resolves to {resolved_folder}"
        msg = (
            f"Folder evidence options: {label} "
            f"(id={evidence_id}, folder={folder}{resolved}): "
            f"file times {'stored' if store_file_times else 'not stored'} in the file list, "
            f"folder writable when added: {writable}"
        )
        if not options_stored:
            msg += "; the options could not be stored with the evidence"
        level = "WARNING" if writable_when_added or not options_stored else "INFO"
        self._logger.log(logging.WARNING if level == "WARNING" else logging.INFO, msg)
        self._write_to_db(level, "evidence", "folder_options", "evidence", evidence_id,
                          {"label": label, "folder": folder,
                           "resolved_folder": resolved_folder,
                           "store_file_times": bool(store_file_times),
                           "writable_when_added": writable_when_added,
                           "options_stored": bool(options_stored)})

    def log_evidence_removed(self, evidence_id: int, label: str, log_files: Optional[List[str]] = None):
        """
        Log the removal of an evidence.

        Args:
            evidence_id: Id of the removed evidence
            label: Its name
            log_files: The log files of the evidence that stay in the case,
                relative to the case folder (``logs/evidence_<id>.log``);
                None if not known
        """
        msg = f"Evidence removed: {label} (id={evidence_id})"
        details: Dict[str, Any] = {"label": label}
        if log_files is not None:
            kept = ", ".join(log_files) if log_files else "none"
            msg += f"; log files kept: {kept}"
            details["log_files"] = list(log_files)
        self._logger.info(msg)
        self._write_to_db("INFO", "evidence", "removed", "evidence", evidence_id, details)

    def log_evidence_removal_failed(
        self,
        evidence_id: int,
        label: str,
        step: str,
        error: BaseException,
        evidence_folder: Optional[str],
        folder_deleted: bool,
    ):
        """
        Log a removal of an evidence that failed, naming the step and what
        was already deleted (see ``removal_failure_text``).
        """
        msg = f"Removal of evidence failed: {label} (id={evidence_id}), " + removal_failure_text(
            step, error, evidence_folder, folder_deleted
        )
        self._logger.warning(msg)
        self._write_to_db(
            "WARNING", "evidence", "removal_failed", "evidence", evidence_id,
            {
                "label": label,
                "step": step,
                "error": f"{type(error).__name__}: {error}",
                "evidence_folder": evidence_folder,
                "folder_deleted": folder_deleted,
            },
        )

    def log_case_replaced_by_import(self, package_path: str, replaced_case_folder: str):
        """
        Log that this case was imported with Overwrite in place of a case.

        Args:
            package_path: The export package the case was imported from
            replaced_case_folder: The folder the replaced case was moved to
                (it is kept as it was)
        """
        msg = (
            f"Case imported from {package_path}; it replaced the case that was "
            f"in this folder, which is kept in {replaced_case_folder}"
        )
        self._logger.warning(msg)
        self._write_to_db("WARNING", "case", "replaced_by_import", "case", None,
                          {"case_number": self.case_number,
                           "package_path": package_path,
                           "replaced_case_folder": replaced_case_folder})

    def log_case_opened(self):
        msg = f"Case opened: {self.case_number}"
        self._logger.info(msg)
        self._write_to_db("INFO", "case", "opened", "case", None, {"case_number": self.case_number})

    def log_case_closed(self):
        msg = f"Case closed: {self.case_number}"
        self._logger.info(msg)
        self._write_to_db("INFO", "case", "closed", "case", None, {"case_number": self.case_number})

    def log_settings_changed(self, setting_name: str, old_value: Any, new_value: Any):
        msg = f"Setting changed: {setting_name} = {new_value} (was: {old_value})"
        self._logger.info(msg)
        self._write_to_db("INFO", "settings", "changed", "setting", None,
                          {"setting": setting_name, "old_value": str(old_value), "new_value": str(new_value)})

    def log_report_generated(self, report_type: str, output_path: str, evidence_id: Optional[int] = None):
        """Log report generation at case level."""
        msg = f"Report generated: {report_type} -> {output_path}"
        if evidence_id:
            msg += f" (evidence_id={evidence_id})"
        self._logger.info(msg)
        self._write_to_db("INFO", "report", "generated", "report", evidence_id,
                          {"report_type": report_type, "output_path": output_path})

    def log_certificate_accepted(
        self,
        evidence_id: Optional[int],
        url: str,
        host: str,
        error_type: str,
        sha256: str,
    ):
        """
        Log that the investigator opened a page in the Sandbox Viewer although
        its certificate is not trusted (issue #184).

        The page shown from then on cannot be shown to come from ``host``.
        ``sha256`` is the fingerprint of the certificate the server sent,
        ``error_type`` what the verification found. The caller gives ``url``
        and ``host`` in their encoded ASCII form (an international name as
        ``xn--...``), so that the record cannot be read as another host.
        """
        self._logger.warning(
            "Sandbox Viewer: certificate accepted although not trusted: "
            "evidence_id=%s, url=%s, host=%s, error=%s, sha256=%s",
            evidence_id, url, host, error_type, sha256,
        )
        self._write_to_db("WARNING", "sandbox", "certificate_accepted", "evidence", evidence_id,
                          {"url": url, "host": host, "error": error_type, "sha256": sha256})

    def log_sandbox_url_opened(
        self,
        evidence_id: Optional[int],
        url: str,
        method: str,
        browser: str,
        firejail_path: Optional[str] = None,
        firefox_system_trust: Optional[str] = None,
    ):
        """
        Log that an address was opened from the case: in the Sandbox Viewer,
        with Open with Firejail or with Open External of the viewer (issue #207).

        ``url`` is the address as it is (the text of the evidence, or the
        address the viewer shows); the formatter of the log writes a
        character that is not printable as an escape, the table keeps the
        text unchanged. ``firejail_path`` is the firejail program that was
        started, ``firefox_system_trust`` what the Firefox trust step did;
        each is left out of the line when it is None.
        """
        msg, args, details = sandbox_url_opened_record(
            url, method, browser, evidence_id, firejail_path, firefox_system_trust
        )
        self._logger.info(msg, *args)
        self._write_to_db("INFO", "sandbox", "url_opened", "evidence", evidence_id, details)

    def _format_size(self, size_bytes: int) -> str:
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if size_bytes < 1024:
                return f"{size_bytes:.1f}{unit}"
            size_bytes /= 1024
        return f"{size_bytes:.1f}PB"

    def close(self):
        for handler in self._logger.handlers[:]:
            handler.close()
            self._logger.removeHandler(handler)


class _CaseContextFilter(logging.Filter):
    """Filter that adds case_number to log records."""

    def __init__(self, case_number: str):
        super().__init__()
        self.case_number = case_number

    def filter(self, record: logging.LogRecord) -> bool:
        record.case_number = self.case_number
        return True


class EvidenceLogger:
    """
    Evidence-level audit logging with file + process_log table.

    Writes to:
    - {case_folder}/logs/evidence_{id}.log (a full file is kept as evidence_{id}.log.<n>)
    - process_log table in evidence database (for structured queries)

    Logger has propagate=False to prevent duplicate writes.
    Uses ExtractorLoggerAdapter for safe %(extractor)s formatting.

    Integration with WorkerCallbacks:
    - WorkerCallbacks.on_log() should call evidence_logger.log_message()
    - WorkerCallbacks.on_step() should call evidence_logger.log_step()
    - This routes UI signals through persistent storage FIRST
    """

    def __init__(
        self,
        case_path: Path,
        evidence_id: int,
        evidence_db_path: Optional[Path],
        max_bytes: int = 100 * 1024 * 1024,
    ):
        """
        Args:
            case_path: The case folder
            evidence_id: Id of the evidence
            evidence_db_path: Its database, for the ``process_log`` rows;
                None for a logger that writes only the file (the last line
                of the log of a removed evidence)
            max_bytes: Size at which a new log file is started
        """
        self.case_path = case_path
        self.evidence_id = evidence_id
        self.evidence_db_path = evidence_db_path

        # Log file in logs/ subdirectory
        logs_dir = case_path / "logs"
        logs_dir.mkdir(exist_ok=True)
        self.log_path = logs_dir / f"evidence_{evidence_id}.log"

        self._logger = self._setup_logger(max_bytes)

    def _setup_logger(self, max_bytes: int) -> ExtractorLoggerAdapter:
        # Create unique logger name to avoid conflicts
        base_logger = logging.getLogger(f"audit.evidence.{self.evidence_id}.{id(self)}")
        base_logger.setLevel(logging.INFO)
        base_logger.propagate = False  # Prevent duplicate writes
        base_logger.handlers.clear()

        handler = KeepAllRotatingFileHandler(self.log_path, max_bytes)
        # One record on one line: a message of an extractor can hold a file
        # name, a path or an error text from the evidence
        handler.setFormatter(OneLineFormatter(
            "%(asctime)sZ %(levelname)-5s [evidence.%(evidence_id)s.%(extractor)s] %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S"
        ))
        base_logger.addHandler(handler)

        # Wrap in adapter with default extractor field
        return ExtractorLoggerAdapter(base_logger, {"extractor": "general", "evidence_id": self.evidence_id})

    def _get_db_conn(self) -> sqlite3.Connection:
        """
        Get connection to evidence database.

        Note: Migrations should have been applied when the database was created
        by DatabaseManager.get_evidence_conn(). This method creates a simple
        connection for writing to the existing schema.
        """
        if self.evidence_db_path is None:
            raise RuntimeError(f"The log of evidence id={self.evidence_id} has no evidence database")
        conn = sqlite3.connect(self.evidence_db_path)
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.row_factory = sqlite3.Row
        return conn

    # --- Extraction lifecycle methods (write to both file and process_log) ---

    def log_extraction_start(
        self,
        extractor: str,
        run_id: str,
        command: Optional[str] = None,
        config: Optional[dict] = None
    ) -> int:
        """
        Log extraction phase start.

        Creates the process_log row of the step and returns its id, which
        ``log_extraction_result`` or ``log_ingestion_complete`` completes.

        Args:
            extractor: Extractor name (``<name>:ingest`` for an ingestion)
            run_id: The run id of the extractor run (#168): the one in its
                manifest and its rows
            command: Stored in ``command`` of the row: the batch id of
                **Run All** and the case-wide run, or the command line of
                an external tool
            config: Optional config dict

        Returns:
            The id of the process_log row
        """
        extra = {"extractor": extractor}
        config_str = f", config={config}" if config else ""
        self._logger.info(f"Extraction started: run_id={run_id}{config_str}", extra=extra)

        # Create process_log entry with enhanced fields
        conn = self._get_db_conn()
        try:
            log_id = create_process_log_enhanced(
                conn,
                self.evidence_id,
                task=f"extract:{extractor}",
                command=command,
                run_id=run_id,
                extractor_name=extractor,
                log_file_path=str(self.log_path)
            )
            conn.commit()
            return log_id
        finally:
            conn.close()

    def log_not_run(
        self,
        extractor: str,
        run_id: str,
        reason: str,
        *,
        status: str = "skipped",
        command: Optional[str] = None,
        log: bool = True,
    ) -> int:
        """
        Record a step that was asked for and did not run (issue #168).

        One process_log row, written whole: its start and end are now. With
        ``status`` ``skipped`` (the default) the extractor or the run
        refused the step (its check said no, its output cannot be used);
        the exit code is NULL, as the step did not fail. With ``error`` the
        check of the step failed; the exit code is 1. ``reason`` goes to
        ``stderr`` and, with the status, to the evidence log.

        Args:
            extractor: Extractor name (``<name>:ingest`` for an ingestion)
            run_id: The run id the step would have had
            reason: Why it did not run
            status: ``skipped`` or ``error``
            command: As for ``log_extraction_start``
            log: False when the caller has written the reason to the
                evidence log already

        Returns:
            The id of the process_log row
        """
        if log:
            write = self._logger.error if status == "error" else self._logger.info
            write(f"Not run ({status}): run_id={run_id}: {reason}", extra={"extractor": extractor})

        exit_code = 1 if status == "error" else None
        conn = self._get_db_conn()
        try:
            log_id = create_process_log_enhanced(
                conn,
                self.evidence_id,
                task=f"extract:{extractor}",
                command=command,
                run_id=run_id,
                extractor_name=extractor,
                log_file_path=str(self.log_path),
            )
            finalize_process_log_enhanced(
                conn, log_id,
                exit_code=exit_code,
                stderr=reason or None,
                status=status,
            )
            conn.commit()
            return log_id
        finally:
            conn.close()

    def log_extraction_result(
        self,
        extractor: str,
        run_id: str,
        records: Optional[int],
        errors: int,
        elapsed_sec: float,
        process_log_id: Optional[int] = None,
        *,
        status: Optional[str] = None,
        reason: Optional[str] = None,
    ):
        """
        Log extraction phase completion and finalize process_log entry.

        Args:
            extractor: Extractor name
            run_id: Run ID from log_extraction_start
            records: What the extraction found: the total of ``discovered``
                in the statistics of this run (#168); None when the
                extractor reports none
            errors: Number of errors
            elapsed_sec: Elapsed time in seconds
            process_log_id: The row of this step, from
                ``log_extraction_start``. Without it no row is written: a
                row of another step is never completed here.
            status: How the extraction ended, stored in the ``status``
                column of the row: ``success``, ``partial`` (the manifest
                says so), ``error``, or ``cancelled`` for a run that was
                cancelled (#177). The exit code is 0 for ``success`` and
                ``partial``, else 1. Without a status the exit code follows
                ``errors`` and the column stays NULL.
            reason: Stored in ``stderr`` of the row (not written to the log
                file here): the error an extraction ended with.
        """
        extra = {"extractor": extractor}
        if status == "cancelled":
            self._logger.warning(
                f"Extraction cancelled: run_id={run_id}, {elapsed_sec:.1f}s elapsed",
                extra=extra
            )
        else:
            self._logger.info(
                f"Extraction {'completed' if status in (None, 'success') else status}: run_id={run_id}, "
                f"{'no count of' if records is None else f'{records:d}'} records, "
                f"{errors} errors, {elapsed_sec:.1f}s elapsed",
                extra=extra
            )

        if status is None:
            exit_code = 0 if errors == 0 else 1
        else:
            exit_code = 0 if status in ("success", "partial") else 1

        # Complete the row of this step (an extraction ingests nothing)
        if process_log_id:
            conn = self._get_db_conn()
            try:
                finalize_process_log_enhanced(
                    conn, process_log_id,
                    exit_code=exit_code,
                    stderr=reason or None,
                    records_extracted=records,
                    records_ingested=None,
                    warnings_json=None,
                    status=status,
                )
                conn.commit()
            finally:
                conn.close()

    def log_ingestion_complete(
        self,
        extractor: str,
        run_id: str,
        records_ingested: int,
        errors: int,
        elapsed_sec: float,
        process_log_id: Optional[int] = None,
        *,
        status: Optional[IngestionStatus] = None,
        reason: Optional[str] = None,
    ):
        """
        Log ingestion phase completion and finalize process_log entry.

        Similar to log_extraction_result but writes to records_ingested column.

        Args:
            extractor: Extractor name (will have :ingest suffix)
            run_id: Run ID from log_extraction_start
            records_ingested: Total records ingested
            errors: Number of errors (0 = success)
            elapsed_sec: Elapsed time in seconds
            process_log_id: The row of this step, from
                ``log_extraction_start``. Without it no row is written: a
                row of another step is never completed here.
            status: How the ingestion ended (``IngestionStatus``). The exit code of the row is 0
                for an ingestion that was kept (``success``, ``partial``),
                else 1. Without a status the exit code follows ``errors``.
            reason: Why it ended ``error``, or what a ``partial`` ingestion
                lacks; stored in ``stderr`` of the row (not written to the
                log file here)
        """
        extra = {"extractor": extractor}
        if status is None:
            exit_code = 0 if errors == 0 else 1
            self._logger.info(
                f"Ingestion completed: run_id={run_id}, {records_ingested} records ingested, {errors} errors, {elapsed_sec:.1f}s elapsed",
                extra=extra
            )
        else:
            exit_code = 0 if IngestionStatus(status).kept else 1
            # Without the reason: an error or a missing file is in the log
            # already, reported when it happened
            log = self._logger.info if status == IngestionStatus.SUCCESS else (
                self._logger.error if status == IngestionStatus.ERROR else self._logger.warning
            )
            log(
                f"Ingestion {status}: run_id={run_id}, {records_ingested} records ingested, "
                f"{elapsed_sec:.1f}s elapsed",
                extra=extra,
            )

        # Complete the row of this step (an ingestion extracts nothing)
        if process_log_id:
            conn = self._get_db_conn()
            try:
                finalize_process_log_enhanced(
                    conn, process_log_id,
                    exit_code=exit_code,
                    stderr=reason or None,
                    records_extracted=None,
                    records_ingested=records_ingested,
                    warnings_json=None,
                    status=status,
                )
                conn.commit()
            finally:
                conn.close()

    # --- General logging methods ---

    def log_message(self, message: str, level: str = "info", extractor: str = "general"):
        """
        Log a general message (called by WorkerCallbacks.on_log).

        This is the main integration point for existing extraction code.
        """
        extra = {"extractor": extractor}
        log_method = getattr(self._logger, level.lower(), self._logger.info)
        log_method(message, extra=extra)

    def log_step(self, step_name: str, extractor: str = "general"):
        """Log a step transition (called by WorkerCallbacks.on_step)."""
        extra = {"extractor": extractor}
        self._logger.info(f"Step: {step_name}", extra=extra)

    def log_tool_invocation(self, extractor: str, command: str):
        extra = {"extractor": extractor}
        self._logger.info(f"Tool invocation: {command}", extra=extra)

    def log_tool_result(self, extractor: str, exit_code: int, elapsed_sec: float):
        extra = {"extractor": extractor}
        status = "completed" if exit_code == 0 else f"failed (exit={exit_code})"
        self._logger.info(f"Tool {status}, {elapsed_sec:.1f}s elapsed", extra=extra)

    def log_artifact_found(self, extractor: str, artifact_type: str, count: int, source: Optional[str] = None):
        extra = {"extractor": extractor}
        source_str = f" from {source}" if source else ""
        self._logger.info(f"Found {count} {artifact_type}{source_str}", extra=extra)

    def log_warning(self, extractor: str, message: str):
        extra = {"extractor": extractor}
        self._logger.warning(message, extra=extra)

    def log_error(self, extractor: str, message: str):
        extra = {"extractor": extractor}
        self._logger.error(message, extra=extra)

    # --- Investigator action methods (per-evidence scoped) ---

    def log_report_generated(self, report_type: str, output_path: str):
        """Log report generation for this evidence."""
        extra = {"extractor": "reports"}
        self._logger.info(f"Report generated: {report_type} -> {output_path}", extra=extra)

    def log_tag_applied(self, artifact_type: str, artifact_id: int, tag_name: str):
        """Log tag applied to an artifact."""
        extra = {"extractor": "tagging"}
        self._logger.info(f"Tag applied: '{tag_name}' to {artifact_type} id={artifact_id}", extra=extra)

    def log_tag_removed(self, artifact_type: str, artifact_id: int, tag_name: str):
        """Log tag removed from an artifact."""
        extra = {"extractor": "tagging"}
        self._logger.info(f"Tag removed: '{tag_name}' from {artifact_type} id={artifact_id}", extra=extra)

    def log_note_added(self, artifact_type: str, artifact_id: int):
        """Log note added to an artifact."""
        extra = {"extractor": "notes"}
        self._logger.info(f"Note added to {artifact_type} id={artifact_id}", extra=extra)

    def log_download_acquired(self, url: str, local_path: str, sha256: Optional[str] = None):
        """Log investigator download acquisition."""
        extra = {"extractor": "downloads"}
        hash_str = f", sha256={sha256[:16]}..." if sha256 else ""
        self._logger.info(f"Download acquired: {url} -> {local_path}{hash_str}", extra=extra)

    def log_image_relinked(self, old_source_path: str, new_source_path: str, summary: str):
        """Log that this evidence was pointed at its moved image (Relink Image, #41)."""
        self._logger.info(
            f"Evidence image relinked from {old_source_path} to {new_source_path}; {summary}",
            extra={"extractor": "relink"},
        )

    def log_image_relink_refused(self, source_path: str, selected_path: str, reason: str, summary: str = ""):
        """Log that Relink Image did not change the path of this evidence (#41)."""
        msg = f"Evidence image not relinked (path {source_path}, selected {selected_path}): {reason}"
        if summary:
            msg += f"; {summary}"
        self._logger.warning(msg, extra={"extractor": "relink"})

    def log_evidence_removed(
        self, label: str, source_path: Optional[str], evidence_folder: Optional[str], folder_deleted: bool
    ):
        """
        Log the removal of this evidence from the case: the last line of its log.

        Written by ``AuditLogger.end_removed_evidence_log``, which closes the
        log after it. ``evidence_folder`` is None when the name of the
        evidence gives no folder name.
        """
        extra = {"extractor": "removal"}
        if evidence_folder is None:
            folder = "It had no evidence folder (its name gives no folder name)"
        else:
            folder = f"Its folder {evidence_folder} was {'deleted' if folder_deleted else 'not there'}"
        self._logger.info(
            f"Evidence removed from the case: {label} "
            f"(id={self.evidence_id}, path={source_path if source_path is not None else 'unknown'}). "
            f"{folder}; the log files of the evidence are kept and this is their last line.",
            extra=extra,
        )

    def log_removal_failed(
        self, step: str, error: BaseException, evidence_folder: Optional[str], folder_deleted: bool = False
    ):
        """
        Log that a removal of this evidence failed, and what it had deleted.

        Args:
            step: ``"folder"`` (deleting the evidence folder failed, part of
                it may be deleted) or ``"record"`` (deleting the row in the
                case database failed, after the folder)
            error: The error
            evidence_folder: The folder, relative to the case folder
                (``evidences/<name>``); None if the name of the evidence
                gives no folder name
            folder_deleted: For ``"record"``: True if the folder was deleted
                before, False if it was not there
        """
        extra = {"extractor": "removal"}
        self._logger.warning(
            "Removal of the evidence failed " + removal_failure_text(step, error, evidence_folder, folder_deleted),
            extra=extra,
        )

    def tail(self, lines: int = 100) -> List[str]:
        """
        Read last N lines from log file for UI display.

        Called by _build_logs_tab to load persisted logs on tab open.
        """
        if not self.log_path.exists():
            return []

        try:
            with open(self.log_path, "r", encoding="utf-8") as f:
                all_lines = f.readlines()
                return [line.rstrip() for line in all_lines[-lines:]]
        except Exception:
            return []

    def close(self):
        """Close the log file; a record logged after this is not written to it."""
        base_logger = self._logger.logger  # Get underlying logger from adapter
        for handler in base_logger.handlers[:]:
            handler.close()
            base_logger.removeHandler(handler)


# --- Enhanced process_log helpers (backward compatible) ---

def create_process_log_enhanced(
    conn: sqlite3.Connection,
    evidence_id: Optional[int],
    task: str,
    command: Optional[str],
    run_id: Optional[str] = None,
    extractor_name: Optional[str] = None,
    extractor_version: Optional[str] = None,
    log_file_path: Optional[str] = None,
    warnings_json: Optional[str] = None,
) -> int:
    """
    Create process_log entry with enhanced fields.

    Backward compatible: new columns are optional and default to NULL.
    Existing code using create_process_log() continues to work.
    ``warnings_json`` can be set when the row is created (the tool record of
    a program call, #126), so that a row that is never finished has it.
    """
    ts_utc = datetime.now(timezone.utc).isoformat()
    cursor = conn.execute(
        """
        INSERT INTO process_log (
            evidence_id, task, command, started_at_utc,
            run_id, extractor_name, extractor_version, log_file_path,
            warnings_json
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (evidence_id, task, command, ts_utc, run_id, extractor_name, extractor_version,
         log_file_path, warnings_json)
    )
    return cursor.lastrowid


def finalize_process_log_enhanced(
    conn: sqlite3.Connection,
    log_id: int,
    *,
    exit_code: Optional[int],
    stdout: Optional[str] = None,
    stderr: Optional[str] = None,
    records_extracted: Optional[int] = None,
    records_ingested: Optional[int] = None,
    warnings_json: Optional[str] = None,
    status: Optional[str] = None,
) -> bool:
    """
    Finalize process_log entry with enhanced fields.

    Backward compatible: new columns are optional. ``status`` says how the
    step ended (``success``, ``partial``, ``error``, ``cancelled``;
    ``skipped`` for a step that did not run, #168); a step that records none
    leaves the column as it is.

    A row is completed once: a row that has ended (``finished_at_utc`` is
    set) is not changed (issue #168, audit records are append-only).
    Returns whether the row was completed.
    """
    ts_utc = datetime.now(timezone.utc).isoformat()
    if status is not None:
        cursor = conn.execute(
            """
            UPDATE process_log
            SET finished_at_utc = ?, exit_code = ?, stdout = ?, stderr = ?,
                records_extracted = ?, records_ingested = ?, warnings_json = ?,
                status = ?
            WHERE id = ? AND finished_at_utc IS NULL
            """,
            (ts_utc, exit_code, stdout, stderr, records_extracted, records_ingested,
             warnings_json, status, log_id)
        )
        return cursor.rowcount > 0
    cursor = conn.execute(
        """
        UPDATE process_log
        SET finished_at_utc = ?, exit_code = ?, stdout = ?, stderr = ?,
            records_extracted = ?, records_ingested = ?, warnings_json = ?
        WHERE id = ? AND finished_at_utc IS NULL
        """,
        (ts_utc, exit_code, stdout, stderr, records_extracted, records_ingested, warnings_json, log_id)
    )
    return cursor.rowcount > 0
