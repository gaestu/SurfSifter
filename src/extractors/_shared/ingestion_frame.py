"""
The frame of an ingestion (issue #155).

Every ``run_ingestion`` runs inside ``ingestion_frame``; ``BaseExtractor``
puts it around the method of every extractor class. The frame keeps three
rules, the same for all extractors:

**An ingestion is one transaction.** It completes, or the database stays as
it was before. The commits and rollbacks of the extractor and of the
helpers are held inside the transaction (``core.database.connection``).

**The latest run replaces the earlier one.** Before the extractor writes,
the frame deletes the extractor's rows of the evidence in the tables the
extractor declares (``BaseExtractor.ingestion_tables``), whatever run wrote
them, and never a row of another extractor
(``core.database.helpers.ingestion_rows``). Tags on replaced rows are
carried over to the equal new rows; a picture nobody finds any more is
removed.

**The status says what happened** (``IngestionResult.status``):

- ``cancelled``: the callbacks say cancelled. Everything is rolled back.
- ``error``: the extractor raised, returned ``False`` or ``None``, or
  reported errors (``callbacks.on_error``, or failed files in its result)
  and wrote no row. Everything is rolled back: the rows of the earlier
  ingestion stay. The same when it reported errors and wrote nothing but
  Browser Inventory rows (the file list of the run, with the error of each
  file) while there are earlier rows: an ingestion that could read nothing
  never replaces rows.
- ``partial``: the extractor reported errors or failed files and wrote
  rows: it kept what could be read. The result names what is missing.
  Also when it wrote only Browser Inventory rows and the extractor had no
  earlier rows: nothing is lost, and the inventory lists the files that
  could not be read.
- ``success``: otherwise.

The counts of the result are counted by the frame in the database.

**Disk space** (issue #181, ``core.database.helpers.ingestion_space``).
Before the transaction begins, the free space on the disk of the evidence
database is compared with an estimate of what the ingestion needs; when it
is less, cutting the ``-wal`` file back is tried once and, when it was cut
back, the free space is compared again; when it is still less, the
ingestion does not start and ends ``error``. After the transaction has ended (commit or rollback), a
truncating checkpoint gives the space of the ``-wal`` file back. Its
outcome is a line of the application log (and of the log of the run,
which the worker writes into the evidence log too, when the file was not
cut back) and never changes the result.
"""
from __future__ import annotations

import functools
import sqlite3
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from core.database.connection import HeldConnectionProxy
from core.database.helpers.ingestion_rows import ExtractorRows, LostTag, RemovedMatches
from core.database.helpers.ingestion_space import (
    AFTER_INGESTION,
    BEFORE_REFUSAL,
    CUT_BACK,
    FAILED,
    NO_FILE,
    NO_WAL,
    NOT_CHECKED,
    TOO_LITTLE,
    SpaceCheck,
    WalCutBack,
    check_space,
    cut_back_wal,
    error_text,
)
from core.database.helpers.transactions import IngestionTransaction, commits_held
from core.ingestion_status import IngestionStatus
from core.logging import get_logger

__all__ = [
    "IngestionResult",
    "as_ingestion_result",
    "earlier_artifact_rows",
    "ingestion_frame",
    "run_framed_ingestion",
]

LOGGER = get_logger("extractors._shared.ingestion_frame")

# Tables an extractor can declare whose rows are notes about the run, not
# artifacts: they are replaced like the others and not counted as records.
# ``extracted_files`` is the list of the files Bulk Extractor and Swiftbeaver
# carved; they write it for every file, also when no picture could be
# ingested, so it does not say that anything was read.
_NOT_RECORDS = frozenset({"extraction_warnings", "extracted_files"})

# The Browser Inventory: one row per file of the run, written before the
# file is read and marked with its error when it cannot be. Its rows count
# as records, but an ingestion that reported errors and wrote nothing else
# has read nothing: it must not replace the rows of an earlier ingestion.
_FILE_LIST_TABLES = frozenset({"browser_cache_inventory"})

# Errors an extractor reported that are kept in the result (the log has
# every one), and the length each is cut to
_ERRORS_KEPT = 50
_ERROR_LENGTH = 1000

# Length of the reason kept in process_log (the log has all of it)
_STORED_REASON_LENGTH = 4000

# Keys of an extractor's own result that count files it could not ingest
_FAILED_KEYS = ("failed_files", "errors")

# Lost tags named one by one in the log; above that the rest is counted
_LOST_TAGS_LOGGED = 200

_FRAMED_MARK = "__ingestion_framed__"


class IngestionResult:
    """
    The result of an ingestion: one form for every extractor.

    It is true when the ingestion was kept (``success`` or ``partial``).

    Attributes:
        status: ``success``, ``partial``, ``error`` or ``cancelled``
        counts: The dict of counts the extractor's own code returned (empty
            when that returned a bool)
        records: Artifact rows the ingestion wrote, counted in the database
        written: Rows written per table
        replaced: Rows of earlier ingestions deleted per table (as in the
            transaction; with ``error`` or ``cancelled`` they are back)
        missing: What a ``partial`` result lacks (the errors the extractor
            reported)
        error: Why the ingestion ended ``error`` ("" otherwise)
        raised: Whether ``error`` is that of an exception, whose traceback is
            in processing.log (#235)
        tags_carried: Tags moved from replaced rows to the equal new rows
        tags_lost: Tags removed because their row has no equal new row
        images_removed: Pictures removed because no extractor finds them
            any more
        matches_removed: The matches against hash lists that went with
            removed pictures (one entry per picture that had any)
    """

    def __init__(
        self, counts: Optional[Dict[str, Any]] = None, *, status: IngestionStatus = IngestionStatus.SUCCESS
    ) -> None:
        self.counts: Dict[str, Any] = dict(counts or {})
        self.status = IngestionStatus(status)
        self.records: int = 0
        self.written: Dict[str, int] = {}
        self.replaced: Dict[str, int] = {}
        self.missing: List[str] = []
        self.error: str = ""
        self.raised: bool = False
        self.tags_carried: int = 0
        self.tags_lost: List[LostTag] = []
        self.images_removed: int = 0
        self.matches_removed: List[RemovedMatches] = []

    @property
    def ok(self) -> bool:
        """Whether the ingestion was kept (``success`` or ``partial``)."""
        return self.status.kept

    def __bool__(self) -> bool:
        return self.ok

    @property
    def reason(self) -> str:
        """Why the ingestion ended ``error``, or what a ``partial`` one lacks ("" otherwise)."""
        if self.status == IngestionStatus.ERROR:
            return self.error
        if self.status == IngestionStatus.PARTIAL:
            return "; ".join(self.missing)
        return ""

    def short_reason(self, limit: int = 400) -> str:
        """``reason`` cut to ``limit`` characters, for a list or a message; the log has all of it."""
        reason = self.reason
        return reason if len(reason) <= limit else reason[:limit].rstrip() + " ..."

    def stored_reason(self) -> Optional[str]:
        """``reason`` as it is kept in ``process_log``: cut to a fixed length, ``None`` when empty."""
        return self.short_reason(_STORED_REASON_LENGTH) or None

    def change_lines(self) -> List[str]:
        """What the ingestion did to earlier rows, tags and pictures, one line each.

        Empty when it replaced nothing. For the message at the end of an
        ingestion: the investigator must see there that tags were removed,
        not only in the log.
        """
        lines = []
        replaced = sum(self.replaced.values())
        if replaced:
            lines.append(f"Earlier rows of this extractor replaced: {replaced:,}")
        if self.tags_carried:
            lines.append(f"Tags carried over to the new rows: {self.tags_carried:,}")
        if self.tags_lost:
            lines.append(
                f"Tags removed: {len(self.tags_lost):,} (their rows are not in this ingestion; "
                "the log names each)"
            )
        if self.images_removed:
            lines.append(f"Pictures removed that no extractor finds any more: {self.images_removed:,}")
        matches = sum(removed.count for removed in self.matches_removed)
        if matches:
            lines.append(
                f"Matches against hash lists removed with these pictures: {matches:,} (the log names each picture)"
            )
        return lines

    def count_lines(self) -> List[str]:
        """The rows written per table, one line each, for a message or the log."""
        if self.written:
            return [f"{table}: {count:,}" for table, count in sorted(self.written.items()) if count]
        lines = []
        for key, value in self.counts.items():
            if isinstance(value, bool):
                continue
            if isinstance(value, int):
                lines.append(f"{key}: {value:,}")
            elif isinstance(value, (list, tuple)):
                lines.append(f"{key}: {len(value):,}")
        return lines

    def __repr__(self) -> str:
        return (
            f"IngestionResult(status={self.status.value!r}, records={self.records}, "
            f"counts={self.counts!r}, missing={self.missing!r}, error={self.error!r})"
        )


def as_ingestion_result(value: Any) -> IngestionResult:
    """
    The result of a ``run_ingestion`` call as an ``IngestionResult``.

    Every extractor class returns one (the frame makes it). A stand-in that
    returns something else is read the plain way: ``False`` and ``None`` are
    an ``error``, anything else a ``success`` whose records are the numbers
    of the dict.
    """
    if isinstance(value, IngestionResult):
        return value
    if value is None or value is False:
        result = IngestionResult(status=IngestionStatus.ERROR)
        result.error = "The ingestion reported a failure without a reason"
        return result
    result = IngestionResult(value if isinstance(value, dict) else None)
    result.records = _counted_in_result(value)
    return result


class _RecordingCallbacks:
    """The callbacks of the caller; remembers what was reported with ``on_error``."""

    def __init__(self, callbacks) -> None:
        self._callbacks = callbacks
        # The first errors, each cut short; error_count has the number of all.
        # An evidence with very many damaged files must not fill the memory
        # or the process log: the log of the run names every one
        self.errors: List[str] = []
        self.error_count = 0

    def on_error(self, error: str = "", details: str = "", *args, **kwargs):
        self.error_count += 1
        if len(self.errors) < _ERRORS_KEPT:
            text = f"{error}: {details}" if details else str(error)
            if len(text) > _ERROR_LENGTH:
                text = text[:_ERROR_LENGTH].rstrip() + " ..."
            self.errors.append(text)
        return self._callbacks.on_error(error, details, *args, **kwargs)

    def reported(self) -> List[str]:
        """The errors kept, and how many more there were."""
        more = self.error_count - len(self.errors)
        if more > 0:
            return [*self.errors, f"... and {more:,} more error(s); the log names them"]
        return list(self.errors)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._callbacks, name)


def _is_cancelled(callbacks) -> bool:
    try:
        return callbacks.is_cancelled() is True
    except Exception:
        return False


def _failed_count(raw: Any) -> int:
    """Files the extractor's own result counts as not ingested."""
    if not isinstance(raw, dict):
        return 0
    total = 0
    for key in _FAILED_KEYS:
        value = raw.get(key)
        if isinstance(value, bool):
            continue
        if isinstance(value, int):
            total += max(value, 0)
        elif isinstance(value, (list, tuple)):
            total += len(value)
    return total


def _counted_in_result(raw: Any) -> int:
    """Rows a result without a database behind it speaks of (stand-in connections)."""
    if not isinstance(raw, dict):
        return 0
    return sum(
        value for key, value in raw.items()
        if key not in _FAILED_KEYS and isinstance(value, int) and not isinstance(value, bool) and value > 0
    )


def _declared_tables(extractor, config) -> Sequence[str]:
    """The tables this ingestion replaces: what the extractor says for its configuration."""
    declared = tuple(getattr(extractor, "ingestion_tables", ()) or ())
    for_config = getattr(extractor, "ingestion_tables_for", None)
    if callable(for_config):
        chosen = for_config(config if isinstance(config, dict) else {})
        # A stand-in in a test answers with something else
        if isinstance(chosen, (tuple, list)):
            return tuple(chosen)
    return declared


def _own_names(extractor) -> Tuple[str, ...]:
    """The names the extractor's rows carry in ``discovered_by``."""
    return tuple(getattr(extractor, "ingestion_discovered_by", ()) or ()) or (extractor.metadata.name,)


def earlier_artifact_rows(extractor, evidence_conn, evidence_id: int, config: Dict[str, Any]) -> Dict[str, int]:
    """
    The artifact rows of the extractor an ingestion with ``config`` would
    replace, per table (tables without one left out).

    Only rows of this extractor count, not those another one wrote into the
    same table. Notes about a run and the list of its files are no
    artifacts: an ingestion that left only these has read nothing.
    """
    tables = [
        table for table in _declared_tables(extractor, config)
        if table not in _NOT_RECORDS and table not in _FILE_LIST_TABLES
    ]
    if not tables:
        return {}
    return ExtractorRows(
        evidence_conn, evidence_id, extractor.metadata.name, tables, _own_names(extractor)
    ).count_earlier()


def _log(callbacks, message: str, level: str = "info") -> None:
    try:
        callbacks.on_log(message, level)
    except Exception as exc:  # a log line must not change the outcome
        LOGGER.debug("Could not log an ingestion message: %s", exc)


def _set_statistics(extractor_name: str, evidence_id: int, status: IngestionStatus, *, rolled_back: bool) -> None:
    """Give the statistics the outcome the frame found."""
    try:
        from core.statistics_collector import StatisticsCollector

        collector = StatisticsCollector.get_instance()
        if collector is not None:
            collector.end_ingestion(
                evidence_id, extractor_name, status, rolled_back=rolled_back
            )
    except Exception as exc:  # the statistics must not change the outcome
        LOGGER.warning("Could not record the outcome of the ingestion of %s: %s", extractor_name, exc)


def run_framed_ingestion(
    extractor,
    body: Callable[..., Any],
    output_dir: Path,
    evidence_conn,
    evidence_id: int,
    config: Dict[str, Any],
    callbacks,
) -> IngestionResult:
    """
    Run ``body`` (an extractor's own ingestion code) inside the frame.

    Args:
        extractor: The extractor; its ``metadata.name``, ``ingestion_tables``
            and ``ingestion_discovered_by`` say which rows are its own
        body: Called as ``body(output_dir, conn, evidence_id, config,
            callbacks)`` with the connection of the transaction
        output_dir, evidence_conn, evidence_id, config, callbacks: As for
            ``BaseExtractor.run_ingestion``

    Returns:
        The result; never raises for an error of the ingestion (it ends
        ``error``). Only what is not an ``Exception`` is raised again, after
        the rollback.
    """
    name = extractor.metadata.name
    tables: Sequence[str] = _declared_tables(extractor, config)
    names: Sequence[str] = _own_names(extractor)
    not_compared = getattr(extractor, "ingestion_not_compared", None)
    recorder = _RecordingCallbacks(callbacks)

    transaction = IngestionTransaction(evidence_conn)
    conn = transaction.conn
    has_database = isinstance(conn, (sqlite3.Connection, HeldConnectionProxy))

    if has_database:
        refused = _check_space(conn, name, evidence_id, tables, names, not_compared, callbacks)
        if refused is not None:
            try:
                recorder.on_error("Ingestion did not start", refused.error)
            except Exception as exc:  # as in _report: a callback must not change the outcome
                LOGGER.debug("Could not report that the ingestion did not start: %s", exc)
            _set_statistics(name, evidence_id, IngestionStatus.ERROR, rolled_back=True)
            return refused

    try:
        transaction.begin()
    except sqlite3.Error as exc:
        result = IngestionResult(status=IngestionStatus.ERROR)
        if isinstance(exc, sqlite3.ProgrammingError):
            # Not a lock: the connection cannot start one here (inside a unit)
            result.error = f"The ingestion did not start: {exc}"
        else:
            result.error = (
                f"The ingestion did not start: the evidence database could not be locked for writing ({exc}). "
                "Another task may be writing to it"
            )
        LOGGER.error("Ingestion of %s (evidence %s) did not start: %s", name, evidence_id, exc)
        recorder.on_error("Ingestion did not start", result.error)
        _set_statistics(name, evidence_id, IngestionStatus.ERROR, rolled_back=True)
        return result

    rows: Optional[ExtractorRows] = None
    raw: Any = None
    failure: Optional[str] = None
    try:
        if has_database and tables:
            rows = ExtractorRows(
                conn, evidence_id, name, tables, names,
                not_compared=not_compared if isinstance(not_compared, dict) else None,
            )
            rows.mark()
            rows.note_tagged_rows()
            rows.note_found_images()
            rows.delete_earlier()
            # Close the unit: a rollback of the extractor (a file that
            # failed) goes back to here and not to before the delete, or the
            # earlier rows would come back beside the new ones
            conn.commit()
        try:
            raw = body(output_dir, conn, evidence_id, config, recorder)
        except Exception as exc:
            if _is_cancelled(callbacks):
                LOGGER.info("Ingestion of %s ended with an error after a cancel: %s", name, exc)
            else:
                LOGGER.exception("Ingestion of %s (evidence %s) failed", name, evidence_id)
                failure = f"{type(exc).__name__}: {exc}"

        result = IngestionResult(raw if isinstance(raw, dict) else None)
        cancelled = _is_cancelled(callbacks)
        if rows is not None and failure is None and not cancelled:
            rows.set_discovered_by()
            result.written = rows.count_written()
            result.replaced = dict(rows.deleted)
            result.records = sum(
                count for table, count in result.written.items() if table not in _NOT_RECORDS
            )
        elif rows is None:
            result.records = _counted_in_result(raw)

        failed_files = _failed_count(raw)
        if cancelled:
            result.status = IngestionStatus.CANCELLED
        elif failure is not None:
            result.status = IngestionStatus.ERROR
            result.error = failure
            result.raised = True
        elif raw is None or raw is False:
            result.status = IngestionStatus.ERROR
            result.error = "; ".join(recorder.reported()) or "The ingestion reported a failure without a reason"
        elif recorder.error_count or failed_files:
            reported = recorder.reported()
            if failed_files and not reported:
                reported.append(f"{failed_files} file(s) could not be ingested in full; the log names them")
            # Rows that are more than the list of the files of the run
            read = sum(
                count for table, count in result.written.items()
                if table not in _NOT_RECORDS and table not in _FILE_LIST_TABLES
            ) if rows is not None else result.records
            if result.records == 0 or (read == 0 and sum(result.replaced.values()) > 0):
                # Nothing could be read: the earlier rows are not replaced
                result.status = IngestionStatus.ERROR
                result.error = "; ".join(reported)
            else:
                result.status = IngestionStatus.PARTIAL
                result.missing = reported
        else:
            result.status = IngestionStatus.SUCCESS

        if result.ok:
            if rows is not None:
                carried = rows.carry_tags()
                removed, image_tags = rows.remove_images_no_longer_found()
                result.tags_carried = carried.carried
                result.tags_lost = [*carried.lost, *image_tags]
                result.images_removed = removed
                result.matches_removed = list(rows.removed_matches)
            transaction.commit()
        else:
            transaction.rollback()
    except Exception as exc:
        # An error of the frame itself, or a commit that failed
        LOGGER.exception("Ingestion of %s (evidence %s) could not be completed", name, evidence_id)
        if transaction.open:
            try:
                transaction.rollback()
            except Exception as rollback_error:
                LOGGER.error("Rollback of the ingestion of %s failed: %s", name, rollback_error)
        result = IngestionResult(raw if isinstance(raw, dict) else None, status=IngestionStatus.ERROR)
        result.error = f"{type(exc).__name__}: {exc}"
        result.raised = True
    except BaseException:
        if transaction.open:
            try:
                transaction.rollback()
            except Exception as rollback_error:
                LOGGER.error("Rollback of the ingestion of %s failed: %s", name, rollback_error)
        raise

    # The transaction has ended (committed or rolled back): give the space
    # of the -wal file back. Its outcome never changes the result
    cut_back = _cut_back_wal(conn, name, evidence_id)[1] if has_database else []
    _report(name, evidence_id, result, recorder, callbacks)
    for message, level in cut_back:
        _log(callbacks, message, level)
    _set_statistics(name, evidence_id, result.status, rolled_back=not result.ok)
    return result


def _check_space(conn, name: str, evidence_id: int, tables: Sequence[str], names: Sequence[str],
                 not_compared, callbacks) -> Optional[IngestionResult]:
    """
    The check of the free space before an ingestion (issue #181).

    It runs before the transaction begins: it only reads (but for the one
    truncating checkpoint below), and reading the size of the rows the
    ingestion replaces (``dbstat`` reads every page of their tables) takes
    time that is not spent holding the write lock.

    When the free space is too little, cutting the ``-wal`` file back is
    tried once (one left large by an earlier ingestion holds space the new
    one would use again) and, when it was cut back, the free space is
    compared once more; a refusal gives the numbers of the last comparison.

    Never raises for an ``Exception``: a check that cannot be made is the
    value "not checked", with a line in the application log and in the log
    of the run (``callbacks.on_log``; the worker writes it into the
    evidence log too). A declaration the frame refuses (``ValueError``) is
    left to the frame, which ends ``error`` after the begin.

    Returns:
        The result of an ingestion that does not start, or ``None`` when it
        may start (also when the check could not be made; the log says so)
    """
    def not_checked(note: str) -> None:
        message = f"Free space before the ingestion not checked: {note}"
        LOGGER.warning("Ingestion of %s (evidence %s): %s", name, evidence_id, message)
        _log(callbacks, message, "warning")

    count_replaced = None
    if tables:
        try:
            rows = ExtractorRows(
                conn, evidence_id, name, tables, names,
                not_compared=not_compared if isinstance(not_compared, dict) else None,
            )
        except ValueError as exc:
            # A declaration the frame refuses: it meets the same error again
            # after the begin and ends ``error``
            LOGGER.debug("Free space before the ingestion of %s not checked: %s", name, exc)
            return None
        except Exception as exc:
            not_checked(f"the tables of the rows it replaces could not be read ({error_text(exc)})")
            return None
        count_replaced = rows.count_earlier

    def compare() -> Optional[SpaceCheck]:
        try:
            return check_space(conn, count_replaced)
        except Exception as exc:
            not_checked(f"the check failed ({type(exc).__name__}: {exc})")
            return None

    check = compare()
    if check is None:
        return None
    if check.outcome == TOO_LITTLE:
        outcome, lines = _cut_back_wal(conn, name, evidence_id, BEFORE_REFUSAL)
        for message, level in lines:
            _log(callbacks, message, level)
        if outcome.outcome == CUT_BACK:
            check = compare()
            if check is None:
                return None
    if check.outcome == NO_FILE:
        LOGGER.info("Free space before the ingestion of %s (evidence %s) not checked: %s",
                    name, evidence_id, check.note)
        return None
    if check.outcome == NOT_CHECKED:
        not_checked(check.note)
        return None
    if check.note:
        message = f"Free space before the ingestion compared with the reserve alone: {check.note}"
        LOGGER.warning("Ingestion of %s (evidence %s): %s", name, evidence_id, message)
        _log(callbacks, message, "warning")
    if check.outcome != TOO_LITTLE:
        return None
    result = IngestionResult(status=IngestionStatus.ERROR)
    result.error = check.refusal()
    LOGGER.error("Ingestion of %s (evidence %s) did not start: %s", name, evidence_id, result.error)
    return result


def _cut_back_wal(conn, name: str, evidence_id: int,
                  moment: str = AFTER_INGESTION) -> Tuple[WalCutBack, List[Tuple[str, str]]]:
    """
    Cut the -wal file back.

    Every outcome but ``no_wal`` (a debug line) goes to the application log.
    The log of the run (``callbacks.on_log``; the worker writes it into the
    evidence log too) gets a line only when the file was not cut back, or
    when the busy timeout of the connection could not be put back: a line
    that every ingestion of every extractor writes would say nothing there.

    Returns:
        The outcome, and the lines for the log of the run, each with its level
    """
    try:
        outcome = cut_back_wal(conn)
    except Exception as exc:  # the space given back must not change the outcome
        outcome = WalCutBack(FAILED, f"the checkpoint failed ({type(exc).__name__}: {exc})")
    lines: List[Tuple[str, str]] = []
    message = outcome.message(moment)
    if outcome.outcome == NO_WAL:
        LOGGER.debug("Ingestion of %s (evidence %s): the database is not in WAL mode", name, evidence_id)
    elif outcome.outcome == FAILED:
        LOGGER.warning("Ingestion of %s (evidence %s): %s", name, evidence_id, message)
        lines.append((message, "warning"))
    else:
        LOGGER.info("Ingestion of %s (evidence %s): %s", name, evidence_id, message)
        if outcome.outcome != CUT_BACK:
            lines.append((message, "info"))
    restore = outcome.restore_message()
    if restore:
        LOGGER.warning("Ingestion of %s (evidence %s): %s", name, evidence_id, restore)
        lines.append((restore, "warning"))
    return outcome, lines


def _report(name: str, evidence_id: int, result: IngestionResult, recorder, callbacks) -> None:
    """Say the outcome in the log of the run."""
    if result.status == IngestionStatus.CANCELLED:
        _log(callbacks, "Ingestion cancelled: the database was not changed, the rows of an earlier "
                        "ingestion stay", "warning")
        return
    if result.status == IngestionStatus.ERROR:
        # Errors the extractor reported itself are in the log already, also
        # the one it reported and then raised ("ValueError: text" here,
        # "text" in its report)
        reported = "; ".join(recorder.errors)
        raised_text = result.error.partition(": ")[2] if result.error else ""
        if result.error and result.error not in reported and not (raised_text and raised_text in reported):
            try:
                callbacks.on_error("Ingestion failed", result.error)
            except Exception as exc:
                LOGGER.debug("Could not report an ingestion error: %s", exc)
        _log(callbacks, "Ingestion failed: the database was not changed, the rows of an earlier "
                        "ingestion stay", "error")
        return

    replaced = sum(result.replaced.values())
    if replaced:
        _log(callbacks, f"Replaced {replaced:,} row(s) of earlier ingestions of this extractor")
    if result.status == IngestionStatus.PARTIAL:
        _log(callbacks, "Ingestion partial; missing: " + "; ".join(result.missing), "warning")
    if result.tags_carried:
        _log(callbacks, f"Carried {result.tags_carried:,} tag(s) over to the new rows")
    if result.images_removed:
        _log(callbacks, f"Removed {result.images_removed:,} picture(s) that no extractor finds any more")
    for removed in result.matches_removed[:_LOST_TAGS_LOGGED]:
        _log(
            callbacks,
            f"Hash list match removed with its picture: {removed.count:,} match(es) against "
            f"{removed.lists} ({removed.row})",
            "warning",
        )
    if len(result.matches_removed) > _LOST_TAGS_LOGGED:
        _log(callbacks, f"... and {len(result.matches_removed) - _LOST_TAGS_LOGGED:,} more picture(s) with "
                        "removed hash list matches", "warning")
    if result.tags_lost:
        _log(
            callbacks,
            f"{len(result.tags_lost):,} tag(s) were removed: their rows have no equal row "
            "in this ingestion",
            "warning",
        )
        for lost in result.tags_lost[:_LOST_TAGS_LOGGED]:
            _log(callbacks, f"Tag removed: '{lost.tag}' on {lost.table} ({lost.row})", "warning")
        if len(result.tags_lost) > _LOST_TAGS_LOGGED:
            _log(callbacks, f"... and {len(result.tags_lost) - _LOST_TAGS_LOGGED:,} more removed tag(s)",
                 "warning")
    LOGGER.info(
        "Ingestion of %s (evidence %s): %s, %d record(s), %d replaced, %d tag(s) carried, %d lost",
        name, evidence_id, result.status, result.records, replaced,
        result.tags_carried, len(result.tags_lost),
    )


def ingestion_frame(method: Callable[..., Any]) -> Callable[..., IngestionResult]:
    """
    Put the frame around a ``run_ingestion`` method.

    ``BaseExtractor`` applies it to the method of every extractor class. A
    call from inside a running frame on the same connection (a class that
    calls the ``run_ingestion`` of its base class) runs the method as it is:
    it is part of the outer ingestion.
    """
    if getattr(method, _FRAMED_MARK, False):
        return method

    @functools.wraps(method)
    def framed(self, output_dir, evidence_conn, evidence_id, config, callbacks):
        if commits_held(evidence_conn):
            return method(self, output_dir, evidence_conn, evidence_id, config, callbacks)
        return run_framed_ingestion(
            self,
            lambda *args: method(self, *args),
            output_dir, evidence_conn, evidence_id, config, callbacks,
        )

    setattr(framed, _FRAMED_MARK, True)
    return framed
