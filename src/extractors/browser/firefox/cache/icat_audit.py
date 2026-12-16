"""
Firefox Cache - record of the icat calls of a run (#120).

icat runs once per cache file, which can be thousands of calls in one run.
They are recorded in two places:

- one ``process_log`` row per run (task ``icat``, extractor name
  ``<extractor>:icat``): the command with the real icat path and image, the
  run, the icat version, how many calls there were and how many failed, exit
  code 0 when every call exited 0 (otherwise 1), and the failed calls in
  ``stderr`` (sorted, at most FAILURE_SUMMARY_LIMIT);
- the manifest: an ``icat`` block for the run (with the id of the row) and an
  ``icat`` record in the entry of every file icat was run on, with the exact
  argument list, the offset, the exit code and the stderr.

The row has its own extractor name, as ingestion rows have ``<name>:ingest``:
the queries for the last successful extraction and the statistics counters
match the extractor name, and the row is not a run of the extractor.

The row is written through the ``core.audit_logging`` process_log helpers.
A row that cannot be written never fails the run: the run log and the
manifest notes say so, and the manifest still holds the full record.
"""

from __future__ import annotations

import json
import shlex
import sqlite3
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple

from core.audit_logging import (
    create_process_log_enhanced,
    finalize_process_log_enhanced,
)
from core.logging import get_logger

if TYPE_CHECKING:
    from .strategies.base import DiscoveredFile, IcatResult
    from .strategies.icat import IcatExtractionStrategy

LOGGER = get_logger("extractors.cache_firefox.icat_audit")

# process_log task of the icat calls of a Firefox Cache run
ICAT_TASK = "icat"
# The form of every icat call of a run; the manifest entry of each file has
# the exact argument list
COMMAND_TEMPLATE = "icat [-o <offset>] <image> <inode>"
# Failed calls listed in the stderr of the run's process_log row; the
# manifest entries have all of them
FAILURE_SUMMARY_LIMIT = 50


def command_line(icat_path: Optional[str], image: Optional[str]) -> str:
    """COMMAND_TEMPLATE with the real icat path and image; offset and inode
    are given per file."""
    values = {
        "icat": shlex.quote(icat_path) if icat_path else "icat",
        "<image>": shlex.quote(image) if image else "<image>",
    }
    return " ".join(values.get(part, part) for part in COMMAND_TEMPLATE.split(" "))


def call_failed(result: "IcatResult") -> bool:
    """icat itself failed: it did not exit 0 (also a timeout, or a call that
    could not be started). A step after a call that exited 0, such as the
    hash, is not an icat failure."""
    return result.timed_out or result.exit_code != 0


class IcatCallLog:
    """The icat calls of one run: counts, and the failed calls.

    Only the thread that collects the results calls it.
    """

    def __init__(self) -> None:
        self.calls = 0
        self.failed_calls = 0
        self.timed_out_calls = 0
        self.copied = 0
        self._failures: List[Tuple[Tuple[int, int, str], str]] = []

    def record(
        self, file: "DiscoveredFile", offset: int, result: "IcatResult",
    ) -> Dict[str, Any]:
        """Count a call that ran; give the ``icat`` record of its manifest entry."""
        self.calls += 1
        if result.timed_out:
            self.timed_out_calls += 1
        if call_failed(result):
            self.failed_calls += 1
            self._failures.append(self._failure_line(file, offset, result))

        record: Dict[str, Any] = {
            "command": list(result.command) if result.command else None,
            "offset_sectors": offset,
            "exit_code": result.exit_code,
        }
        if result.stderr:
            record["stderr"] = result.stderr
            if result.stderr_truncated:
                record["stderr_truncated"] = True
        if result.timed_out:
            record["timed_out"] = True
        return record

    def summary(self) -> Optional[str]:
        """The failed calls, one line each, in the order of partition, inode
        and path (the same for every run of the same input), at most
        FAILURE_SUMMARY_LIMIT; None without a failed call."""
        if not self._failures:
            return None
        ordered = [line for _, line in sorted(self._failures)]
        lines = ordered[:FAILURE_SUMMARY_LIMIT]
        more = len(ordered) - len(lines)
        if more > 0:
            lines.append(
                f"... and {more} more failed call(s); every call's manifest "
                "entry has its record under icat"
            )
        return "\n".join(lines)

    @staticmethod
    def _failure_line(
        file: "DiscoveredFile", offset: int, result: "IcatResult",
    ) -> Tuple[Tuple[int, int, str], str]:
        if result.timed_out:
            how = "timed out"
        elif result.exit_code is not None:
            how = f"exit code {result.exit_code}"
        else:
            how = "not run"
        first_line = (result.stderr or result.error or "").strip().splitlines()[:1]
        detail = first_line[0][:200] if first_line else ""
        # icat_address: for the row of a named stream the address icat was given
        line = f"inode {file.icat_address} (partition {file.partition_index}, offset {offset}): {how}"
        if detail:
            # repr: control characters of the tool's output are escaped
            line += f": {detail!r}"
        partition = file.partition_index if file.partition_index is not None else -1
        return (partition, file.inode or 0, file.path), line


class IcatRunRecord:
    """The process_log row and the manifest block of one run's icat calls."""

    def __init__(
        self,
        strategy: "IcatExtractionStrategy",
        open_conn: Callable[[], Tuple[Optional[sqlite3.Connection], bool]],
        *,
        evidence_id: Optional[int],
        run_id: str,
        run_dir: Path,
        extractor_name: str,
        extractor_version: str,
    ):
        """
        Args:
            strategy: The icat strategy of the run; its call log counts the calls.
            open_conn: Gives the evidence database connection and whether
                this record opened it (and closes it when finished).
            extractor_name: Name of the extractor; the row gets
                ``<extractor_name>:icat``.
        """
        self._strategy = strategy
        self._open_conn = open_conn
        self._evidence_id = evidence_id
        self._run_id = run_id
        self._run_dir = run_dir
        self._extractor_name = f"{extractor_name}:{ICAT_TASK}"
        self._extractor_version = extractor_version
        self._conn: Optional[sqlite3.Connection] = None
        self._owns_conn = False
        self.process_log_id: Optional[int] = None
        # Why the row could not be written, for the manifest notes
        self.notes: List[str] = []

    def start(self, evidence_fs: Any) -> None:
        """Create the row before the first call."""
        self._strategy.resolve_image(evidence_fs)
        # Probed before the calls: the version recorded is the one that ran
        self._strategy.icat_version()
        try:
            self._conn, self._owns_conn = self._open_conn()
            if self._conn is None:
                raise RuntimeError("no evidence database connection")
            log_id = create_process_log_enhanced(
                self._conn,
                self._evidence_id,
                ICAT_TASK,
                command_line(self._strategy.icat_path, self._strategy.image),
                run_id=self._run_id,
                extractor_name=self._extractor_name,
                extractor_version=self._extractor_version,
                log_file_path=str(self._run_dir),
            )
            self._conn.commit()
            # Only a committed row is named in the manifest
            self.process_log_id = log_id
        except Exception as exc:
            self._rollback()
            self._fail("created", exc)
            self._close()

    def tool_record(self) -> Dict[str, Any]:
        """The icat tool and the counts of its calls."""
        log = self._strategy.call_log
        return {
            "path": self._strategy.icat_path,
            "version": self._strategy.icat_version(),
            "image": self._strategy.image,
            "command_template": COMMAND_TEMPLATE,
            "calls": log.calls,
            "failed_calls": log.failed_calls,
            "timed_out_calls": log.timed_out_calls,
            "copied": log.copied,
        }

    def finish(self, status: str, manifest_name: str) -> None:
        """Finish the row after the last call, whatever the run's outcome."""
        if self.process_log_id is None or self._conn is None:
            return
        record = self.tool_record()
        details = {
            **record,
            "tool": ICAT_TASK,
            "run_status": status,
            "manifest": manifest_name,
        }
        try:
            finalize_process_log_enhanced(
                self._conn,
                self.process_log_id,
                exit_code=0 if record["failed_calls"] == 0 else 1,
                stderr=self._strategy.call_log.summary(),
                records_extracted=record["copied"],
                warnings_json=json.dumps(details, sort_keys=True),
            )
            self._conn.commit()
        except Exception as exc:
            self._rollback()
            self._fail("finished", exc)
        finally:
            self._close()

    def manifest_block(self) -> Dict[str, Any]:
        """The ``icat`` block of the run's manifest."""
        block = self.tool_record()
        block["process_log_id"] = self.process_log_id
        return block

    def _fail(self, what: str, exc: Exception) -> None:
        note = (
            f"The process_log row of the icat calls could not be {what}: "
            f"{type(exc).__name__}: {exc}; the manifest has the record of every call"
        )
        LOGGER.warning(note)
        self.notes.append(note)

    def _rollback(self) -> None:
        """Undo a write that was not committed, so that a later commit on a
        shared connection does not write it after the note said it failed."""
        if self._conn is None:
            return
        try:
            self._conn.rollback()
        except Exception:
            pass

    def _close(self) -> None:
        if self._owns_conn and self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
        self._conn = None
