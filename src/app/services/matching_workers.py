"""Reference list matching service workers."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple

from PySide6.QtCore import QThread, Signal

from core.database import create_process_log, finalize_process_log, insert_hash_matches
from core.logging import get_logger
from core.matching import ReferenceListManager
from extractors._shared.run_check import error_text
from extractors._shared.run_id import new_run_id

if TYPE_CHECKING:
    from core.database import DatabaseManager

logger = get_logger(__name__)

# The process_log task of a list matching run of the File List (#168)
FILE_LIST_MATCHING_TASK = "file_list_matching"


class HashCheckWorker(QThread):
    """
    Worker thread for checking images against text hash lists.

    The run is one ``process_log`` row (task ``hash_check``) with a run id
    of its own, which the ``hash_matches`` rows it writes carry too (issue
    #168). The matches of a list are committed when the list is done, so a
    cancel or an error keeps the lists done before it, whole. The row says
    how the run ended, in the form of migration 0017: ``success``;
    ``partial`` (matches were kept, ``stderr`` names the lists that failed
    or why the run stopped); ``error`` or ``cancelled`` (no match was
    written). ``records_ingested`` is the number of matches written.
    """

    progress = Signal(int, int)  # current, total
    finished = Signal(dict)  # results: {list_name: match_count}
    error = Signal(str)  # error message

    def __init__(self, db_manager, evidence_id: int, selected_hashlists: List[str]):
        super().__init__()
        self.db_manager = db_manager
        self.evidence_id = evidence_id
        self.selected_hashlists = selected_hashlists

    def run(self):
        """Run hash checking in background thread."""
        evidence_conn = None
        log_id = None
        results = {}
        list_errors = []
        # Lists whose matching was committed, and the matches written
        lists_done = 0
        matches_written = 0
        valid_total = 0
        try:
            with closing(sqlite3.connect(self.db_manager.case_db_path)) as conn:
                conn.row_factory = sqlite3.Row
                row = conn.execute(
                    "SELECT label FROM evidences WHERE id = ?",
                    (self.evidence_id,),
                ).fetchone()
                label = row["label"] if row and row["label"] else f"EV-{self.evidence_id:03d}"

            evidence_conn = self.db_manager.get_evidence_conn(self.evidence_id, label=label)
            ref_manager = ReferenceListManager(create_dirs=False)

            cursor = evidence_conn.execute(
                """SELECT id, md5, sha256 FROM images
                WHERE evidence_id = ? AND (md5 IS NOT NULL OR sha256 IS NOT NULL)""",
                (self.evidence_id,),
            )
            images = cursor.fetchall()
            total_images = len(images)

            valid_hashlists = []
            for hashlist_name in self.selected_hashlists:
                try:
                    valid_hashlists.append(ref_manager.validate_list_name(hashlist_name))
                except ValueError as e:
                    results[hashlist_name] = f"Error: {e}"
                    list_errors.append(_format_list_error(hashlist_name, str(e)))

            run_id = new_run_id()
            log_id = create_process_log(
                evidence_conn,
                self.evidence_id,
                "hash_check",
                "lists={lists} images={images}".format(
                    lists=json.dumps(sorted(self.selected_hashlists), ensure_ascii=True),
                    images=total_images,
                ),
                run_id=run_id,
            )
            valid_total = len(valid_hashlists)

            for list_idx, hashlist_name in enumerate(valid_hashlists):
                self._raise_if_interrupted()
                try:
                    hashes, list_version = ref_manager.load_hashlist_with_version(hashlist_name)
                    if not hashes:
                        results[hashlist_name] = 0
                        lists_done += 1
                        continue

                    matches = []
                    for img_idx, img_row in enumerate(images):
                        self._raise_if_interrupted()
                        image_id, md5, sha256 = img_row

                        matched = False
                        matched_hash = None
                        if md5 and md5.lower() in hashes:
                            matched = True
                            matched_hash = md5.lower()
                        elif sha256 and sha256.lower() in hashes:
                            matched = True
                            matched_hash = sha256.lower()

                        if matched:
                            matches.append({
                                "image_id": image_id,
                                "db_name": hashlist_name,
                                "db_md5": matched_hash,
                                "list_name": hashlist_name,
                                "list_version": list_version,
                                "note": None,
                                "hash_sha256": sha256.lower() if sha256 else None,
                                "run_id": run_id,
                            })

                        if (img_idx + 1) % 50 == 0:
                            overall_progress = (list_idx * total_images) + img_idx + 1
                            overall_total = valid_total * total_images
                            self.progress.emit(overall_progress, overall_total)

                    if matches:
                        insert_hash_matches(evidence_conn, self.evidence_id, matches)
                    # The matches of a list are kept whole or not at all
                    evidence_conn.commit()
                    lists_done += 1
                    matches_written += len(matches)

                    results[hashlist_name] = len(matches)

                except _HashCheckCancelled:
                    raise
                except FileNotFoundError:
                    message = "hash list not found"
                    results[hashlist_name] = f"Error: {message}"
                    list_errors.append(_format_list_error(hashlist_name, message))
                except Exception as e:
                    # Nothing of this list is kept
                    evidence_conn.rollback()
                    results[hashlist_name] = f"Error: {e}"
                    list_errors.append(_format_list_error(hashlist_name, str(e)))

            evidence_conn.commit()
            if not list_errors:
                status = "success"
            elif matches_written:
                status = "partial"
            else:
                status = "error"
            # An error here goes to the error path below: the box says it,
            # and the row is written there with the error
            self._finalize_row(
                evidence_conn, log_id, status, matches_written, "\n".join(list_errors),
                raise_errors=True,
            )

            self.finished.emit(results)

        except _HashCheckCancelled:
            if evidence_conn is not None:
                evidence_conn.rollback()
            # Kept: the lists done before the cancel
            status = "partial" if matches_written else "cancelled"
            reason = "cancelled"
            if status == "partial":
                reason = (
                    f"cancelled after {lists_done} of {valid_total} lists; "
                    "the matches of those lists are kept"
                )
            self._finalize_row(
                evidence_conn, log_id, status, matches_written,
                "\n".join(list_errors + [_format_error(reason)]),
            )
        except Exception as e:
            if evidence_conn is not None:
                try:
                    evidence_conn.rollback()
                except sqlite3.Error:
                    logger.warning("Rollback of the hash check failed", exc_info=True)
            self._finalize_row(
                evidence_conn, log_id, "partial" if matches_written else "error",
                matches_written, _format_error(str(e)), stdout_on_error=bool(matches_written),
            )
            self.error.emit(str(e))
        finally:
            if evidence_conn is not None:
                evidence_conn.close()

    def _finalize_row(
        self, evidence_conn, log_id: Optional[int], status: str, matches_written: int,
        stderr: str, *, stdout_on_error: bool = True, raise_errors: bool = False,
    ) -> None:
        """
        Complete the process_log row of the run (once; #168).

        With ``raise_errors`` an error is passed on, else it is logged.
        """
        if evidence_conn is None or log_id is None:
            return
        try:
            finalize_process_log(
                evidence_conn,
                log_id,
                exit_code=0 if status in ("success", "partial") else 1,
                stdout=f"matches={matches_written}" if stdout_on_error else "",
                stderr=stderr,
                status=status,
                records_ingested=matches_written,
            )
        except Exception:
            if raise_errors:
                raise
            logger.warning(
                "Could not finalize the process_log row %s of the hash check", log_id, exc_info=True
            )

    def _raise_if_interrupted(self) -> None:
        if self.isInterruptionRequested():
            raise _HashCheckCancelled()


class _HashCheckCancelled(Exception):
    """Raised when hash checking is cancelled cooperatively."""


def _format_list_error(list_name: str, message: str) -> str:
    return json.dumps(
        {"list": list_name, "error": message},
        ensure_ascii=True,
        sort_keys=True,
    )


def _format_error(message: str) -> str:
    return json.dumps({"error": message}, ensure_ascii=True, sort_keys=True)


class FileListMatchWorker(QThread):
    """
    Worker thread for file list reference matching.

    Matches file_list entries against hash lists and file lists
    using ReferenceListMatcher.

    Extracted from features/file_list/tab.py
    """

    progress = Signal(int, int)  # current, total
    finished = Signal(dict)  # results: {list_name: match_count}
    error = Signal(str)  # error message

    def __init__(
        self,
        db_manager: "DatabaseManager",
        evidence_id: int,
        selected_lists: List[Tuple[str, str]],
    ):
        """
        Initialize file list match worker.

        Args:
            db_manager: DatabaseManager instance (creates new connection in thread)
            evidence_id: Evidence ID
            selected_lists: List of (list_type, list_name) tuples
                - list_type: "hashlist" or "filelist"
                - list_name: Name of the reference list
        """
        super().__init__()
        self.db_manager = db_manager
        self.evidence_id = evidence_id
        self.selected_lists = selected_lists

    def run(self):
        """Run matching in background thread.

        Stops when interruption is requested (issue #202): before each list,
        and in the matching of a list each time the matcher reports progress
        (every 100 file list entries, and once more before its commit). The
        matcher commits a list when it is done, so the matches of the lists
        done before the stop stay; those of the list in work are rolled back.
        A stopped run emits neither ``finished`` nor ``error``.

        The run is one ``process_log`` row (task ``file_list_matching``)
        with a run id of its own, which the matches it writes carry too
        (issue #168). It says how the run ended, in the form of migration
        0017: ``success``; ``partial`` (matches were kept, ``stderr`` says
        why the run stopped); ``error`` or ``cancelled`` (no match was
        written). ``records_ingested`` is the number of matches written.
        """
        try:
            from core.matching import ReferenceListMatcher

            # Get evidence label from case database
            label = self._get_evidence_label()

            # Get evidence database connection (thread-local)
            evidence_conn = self.db_manager.get_evidence_conn(
                self.evidence_id, label=label
            )

            log_id = None
            results = {}
            try:
                run_id = new_run_id()
                log_id = create_process_log(
                    evidence_conn,
                    self.evidence_id,
                    FILE_LIST_MATCHING_TASK,
                    "lists={lists}".format(lists=json.dumps(
                        [f"{list_type}:{list_name}" for list_type, list_name in self.selected_lists],
                        ensure_ascii=True,
                    )),
                    run_id=run_id,
                )
                matcher = ReferenceListMatcher(evidence_conn, self.evidence_id, run_id=run_id)

                total_lists = len(self.selected_lists)
                for i, (list_type, list_name) in enumerate(self.selected_lists):
                    self._raise_if_interrupted()

                    def progress_callback(current: int, total: int):
                        self._raise_if_interrupted()
                        # Report progress across all lists
                        if total > 0:
                            overall_current = (i * 1000) + int(current * 1000 / total)
                        else:
                            overall_current = i * 1000
                        overall_total = total_lists * 1000
                        self.progress.emit(overall_current, overall_total)

                    if list_type == "hashlist":
                        matches = matcher.match_hashlist(list_name, progress_callback)
                    else:  # filelist
                        matches = matcher.match_filelist(list_name, progress_callback)

                    results[list_name] = matches

                self._finalize_row(evidence_conn, log_id, "success", results, None)
                self.finished.emit(results)

            except _FileListMatchCancelled:
                # The matches of the list in work are not committed yet
                evidence_conn.rollback()
                logger.info(
                    "FileListMatchWorker cancelled; lists matched before the cancel: %d",
                    len(results),
                )
                if sum(results.values()):
                    self._finalize_row(
                        evidence_conn, log_id, "partial", results,
                        f"cancelled after {len(results)} of {len(self.selected_lists)} lists; "
                        "the matches of those lists are kept",
                    )
                else:
                    self._finalize_row(evidence_conn, log_id, "cancelled", results, "cancelled")
            except Exception as e:
                # The matches of the list in work are not committed yet
                try:
                    evidence_conn.rollback()
                except sqlite3.Error:
                    logger.warning("Rollback of the list matching failed", exc_info=True)
                self._finalize_row(
                    evidence_conn, log_id, "partial" if sum(results.values()) else "error",
                    results, f"{type(e).__name__}: {e}",
                )
                raise
            finally:
                evidence_conn.close()

        except Exception as e:
            logger.exception("FileListMatchWorker error")
            self.error.emit(str(e))

    def _finalize_row(
        self, evidence_conn, log_id: Optional[int], status: str,
        results: Dict[str, int], reason: Optional[str],
    ) -> None:
        """Complete the process_log row of the run (once; #168)."""
        if log_id is None:
            return
        written = sum(results.values())
        try:
            finalize_process_log(
                evidence_conn,
                log_id,
                exit_code=0 if status in ("success", "partial") else 1,
                stdout=json.dumps(
                    {"matches": written, "lists": results}, ensure_ascii=True, sort_keys=True
                ),
                stderr=reason,
                status=status,
                records_ingested=written,
            )
        except Exception:
            logger.warning(
                "Could not finalize the process_log row %s of the list matching", log_id, exc_info=True
            )

    def _raise_if_interrupted(self) -> None:
        if self.isInterruptionRequested():
            raise _FileListMatchCancelled()

    def _get_evidence_label(self) -> str:
        """Get evidence label from case database."""
        with sqlite3.connect(self.db_manager.case_db_path) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT label FROM evidences WHERE id = ?",
                (self.evidence_id,),
            ).fetchone()
            return row["label"] if row and row["label"] else f"EV-{self.evidence_id:03d}"


class _FileListMatchCancelled(Exception):
    """Raised when file list matching is cancelled cooperatively."""


class UrlMatchWorker(QThread):
    """
    Worker thread for URL reference list matching.

    Matches URLs against URL lists using URLMatcher.

    Extracted from features/urls/tab.py
    """

    progress = Signal(int, int)  # current, total
    finished = Signal(dict)  # results: {list_name: match_count}
    error = Signal(str)  # error message

    def __init__(
        self,
        db_manager: "DatabaseManager",
        evidence_id: int,
        selected_lists: List[Tuple[str, str]],
    ):
        """
        Initialize URL match worker.

        Args:
            db_manager: DatabaseManager instance
            evidence_id: Evidence ID
            selected_lists: List of (list_name, list_path) tuples
        """
        super().__init__()
        self.db_manager = db_manager
        self.evidence_id = evidence_id
        self.selected_lists = selected_lists

    def run(self):
        """Run URL matching in background thread."""
        try:
            from core.matching import URLMatcher

            if self.isInterruptionRequested():
                return

            # Get evidence label from case database
            label = self._get_evidence_label()

            # Get evidence database connection (thread-local)
            evidence_conn = self.db_manager.get_evidence_conn(
                self.evidence_id, label=label
            )

            try:
                matcher = URLMatcher(evidence_conn, self.evidence_id)
                results = {}

                total_lists = len(self.selected_lists)
                for i, (list_name, list_path) in enumerate(self.selected_lists):
                    if self.isInterruptionRequested():
                        logger.info("UrlMatchWorker interrupted before list '%s'", list_name)
                        return

                    def progress_callback(current: int, total: int):
                        if self.isInterruptionRequested():
                            raise InterruptedError("URL matching interrupted")

                        # Report progress across all lists
                        if total > 0:
                            overall_current = (i * 1000) + int(current * 1000 / total)
                        else:
                            overall_current = i * 1000
                        overall_total = total_lists * 1000
                        self.progress.emit(overall_current, overall_total)

                    # Match URLs against this list
                    match_result = matcher.match_urls(
                        list_name,
                        list_path,
                        progress_callback,
                        should_interrupt=self.isInterruptionRequested,
                    )
                    results[list_name] = match_result["matched"]

                if self.isInterruptionRequested():
                    logger.info("UrlMatchWorker interrupted after processing lists")
                    return
                self.finished.emit(results)

            finally:
                evidence_conn.close()
                try:
                    self.db_manager.close_thread_connections()
                except Exception:
                    pass

        except InterruptedError:
            logger.info("UrlMatchWorker interrupted")
            return
        except Exception as e:
            # The traceback goes to processing.log, not into the message (#235)
            logger.exception("UrlMatchWorker error")
            self.error.emit(error_text(e))

    def _get_evidence_label(self) -> str:
        """Get evidence label from case database."""
        with sqlite3.connect(self.db_manager.case_db_path) as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(
                "SELECT label FROM evidences WHERE id = ?",
                (self.evidence_id,),
            ).fetchone()
            return row["label"] if row and row["label"] else f"EV-{self.evidence_id:03d}"


# Backward compatibility aliases
MatchWorker = FileListMatchWorker
