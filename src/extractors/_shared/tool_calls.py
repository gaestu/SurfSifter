"""
process_log rows of the external programs an extraction starts (issue #126).

Every call of an external program (fls, bulk_extractor, SwiftBeaver) gets
one ``process_log`` row, in the form of the icat row of Firefox Cache (#120):

- ``task``: the tool; ``command``: the argument list as one shell line
  (``shlex.join``); ``run_id``: the run id of the extractor run;
- ``extractor_name``: ``<extractor>:<tool>``, so that the row is not taken
  for a run of the extractor (the queries for the last successful
  extraction match the extractor name exactly);
- ``extractor_version``, and the run folder in ``log_file_path``;
- ``exit_code`` and ``stderr`` of the program; ``exit_code`` is NULL for a
  program that could not be started or did not end (a timeout), negative
  for a program ended by a signal (a terminate after Cancel);
- ``status``: ``success`` (exit code 0), ``error`` or ``cancelled`` (stopped
  after Cancel); a row of an earlier version can also say ``partial``
  (stopped by a limit of the run);
- ``warnings_json``: the tool record: tool, path, version, the argument
  list, and the details the extractor adds.

The row is created and committed before the program starts, with the tool
record, so that a run that never finishes it (the application ended) still
shows the call, its path and version; it is finished once, after the
program ended. ``stderr`` is cut at STDERR_LIMIT characters, in the row and
in the record of the call for the manifest (``ToolCall.record``); both say
so (``stderr_truncated``, ``stderr_characters``).

A row that cannot be written never fails the run: a warning goes to the
log and to ``ToolCallLog.notes``, which the extractor writes into its
manifest beside the records of the calls.

The rows are written on the connection the source gives and committed
there. A caller that passes the connection it writes on itself (File List)
must have committed its own rows before a call starts or ends: a commit
here would write them, and a rollback after a failed row write would take
back what is not committed.
"""

from __future__ import annotations

import json
import queue
import shlex
import sqlite3
import subprocess
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple

from core.audit_logging import (
    create_process_log_enhanced,
    finalize_process_log_enhanced,
)
from core.logging import get_logger
from core.subprocess_env import clean_subprocess_env

LOGGER = get_logger("extractors._shared.tool_calls")

__all__ = [
    "CANCELLED",
    "CANCEL_POLL_SECONDS",
    "ERROR",
    "STDERR_LIMIT",
    "SUCCESS",
    "ConnectionSource",
    "StreamedRun",
    "ToolCall",
    "ToolCallLog",
    "evidence_connection_source",
    "run_streamed",
    "status_of_exit",
]

# How a call ended (process_log.status)
SUCCESS = "success"
ERROR = "error"
CANCELLED = "cancelled"

# Characters of stderr kept in the process_log row and in the manifest
# record of a call: a damaged image can make a program write millions of
# error lines
STDERR_LIMIT = 100_000

# Gives the evidence database connection and whether the caller closes it
# after the write (a connection of its own); (None, False) without one
ConnectionSource = Callable[[], Tuple[Optional[sqlite3.Connection], bool]]


def evidence_connection_source(config: Mapping[str, Any]) -> ConnectionSource:
    """The connection for the rows of a run, from the run's config.

    ``config["evidence_conn"]`` when the worker gave one; else the
    connection ``config["db_manager"]`` keeps for this thread and the
    evidence of the run. Neither is closed here: the worker closes its
    connection, and the database manager owns the ones it keeps (closing
    one would break any other code of the thread that holds it).
    """
    def open_conn() -> Tuple[Optional[sqlite3.Connection], bool]:
        conn = config.get("evidence_conn")
        if conn is not None:
            return conn, False
        db_manager = config.get("db_manager")
        evidence_id = config.get("evidence_id")
        evidence_label = config.get("evidence_label")
        if db_manager is not None and evidence_id is not None and evidence_label:
            return db_manager.get_evidence_conn(evidence_id, evidence_label), False
        return None, False

    return open_conn


def status_of_exit(exit_code: Optional[int]) -> str:
    """``success`` for exit code 0, else ``error``."""
    return SUCCESS if exit_code == 0 else ERROR


def _cut_stderr(stderr: Optional[str]) -> Tuple[Optional[str], Dict[str, Any]]:
    """stderr cut at STDERR_LIMIT, and the keys that say it was cut."""
    if stderr is None or len(stderr) <= STDERR_LIMIT:
        return stderr, {}
    return stderr[:STDERR_LIMIT], {"stderr_truncated": True, "stderr_characters": len(stderr)}


class ToolCall:
    """One call of an external program and its process_log row."""

    def __init__(
        self,
        log: "ToolCallLog",
        tool: str,
        command: Sequence[str],
        *,
        path: Optional[str],
        version: Optional[str],
        details: Optional[Mapping[str, Any]] = None,
    ):
        self._log = log
        self.tool = tool
        self.command: List[str] = [str(part) for part in command]
        self.path = str(path) if path is not None else None
        self.version = version
        self.details: Dict[str, Any] = dict(details or {})
        self.process_log_id: Optional[int] = None
        self.exit_code: Optional[int] = None
        self.stderr: Optional[str] = None
        self.status: Optional[str] = None
        self.finished = False

    @property
    def command_line(self) -> str:
        return shlex.join(self.command)

    def finish(
        self,
        *,
        exit_code: Optional[int],
        stderr: Optional[str],
        status: Optional[str] = None,
        details: Optional[Mapping[str, Any]] = None,
    ) -> None:
        """Record how the call ended and finish its row (once).

        ``status`` defaults to ``success`` for exit code 0, else ``error``.
        """
        if self.finished:
            return
        self.finished = True
        self.exit_code = exit_code
        self.stderr, cut = _cut_stderr(stderr or None)
        self.details.update(cut)
        self.status = status or status_of_exit(exit_code)
        if details:
            self.details.update(details)
        self._log._finish_row(self)

    def tool_details(self) -> Dict[str, Any]:
        """The tool record of the row (``warnings_json``)."""
        return {
            **self.details,
            "tool": self.tool,
            "path": self.path,
            "version": self.version,
            "arguments": list(self.command),
        }

    def record(self) -> Dict[str, Any]:
        """The record of the call for a manifest."""
        return {
            **self.tool_details(),
            "command": self.command_line,
            "exit_code": self.exit_code,
            "status": self.status,
            "stderr": self.stderr,
            "process_log_id": self.process_log_id,
        }


class ToolCallLog:
    """The external program calls of one extractor run.

    Only the thread that runs the extraction uses it.
    """

    def __init__(
        self,
        connection_source: Optional[ConnectionSource],
        *,
        evidence_id: Optional[int],
        run_id: str,
        extractor_name: str,
        extractor_version: Optional[str],
        run_dir: Any,
    ):
        """
        Args:
            connection_source: Gives the evidence database connection
                (``evidence_connection_source``); None: no rows, the calls
                are recorded only in the manifest (``records_only``).
            extractor_name: Name of the extractor; a row gets
                ``<extractor_name>:<tool>``.
            run_dir: The run folder (``log_file_path`` of the rows).
        """
        self._source = connection_source
        self._evidence_id = evidence_id
        self._run_id = run_id
        self._extractor_name = extractor_name
        self._extractor_version = extractor_version
        self._run_dir = str(run_dir) if run_dir is not None else None
        self.calls: List[ToolCall] = []
        # Why a row could not be written, for the manifest
        self.notes: List[str] = []
        self._no_connection_noted = False

    @classmethod
    def for_run(
        cls,
        config: Mapping[str, Any],
        *,
        evidence_id: Optional[int],
        run_id: str,
        extractor_name: str,
        extractor_version: Optional[str],
        run_dir: Any,
    ) -> "ToolCallLog":
        """The log of an extractor run, writing its rows on the connection
        of the run's config (``evidence_connection_source``)."""
        return cls(
            evidence_connection_source(config),
            evidence_id=evidence_id,
            run_id=run_id,
            extractor_name=extractor_name,
            extractor_version=extractor_version,
            run_dir=run_dir,
        )

    @classmethod
    def records_only(cls) -> "ToolCallLog":
        """A log that writes no rows: the calls are only in its records."""
        return cls(
            None, evidence_id=None, run_id="", extractor_name="",
            extractor_version=None, run_dir=None,
        )

    def start(
        self,
        tool: str,
        command: Sequence[str],
        *,
        path: Optional[str],
        version: Optional[str],
        details: Optional[Mapping[str, Any]] = None,
    ) -> ToolCall:
        """Create and commit the row of a call; call it before the program starts."""
        call = ToolCall(self, tool, command, path=path, version=version, details=details)
        self.calls.append(call)

        def write(conn: sqlite3.Connection) -> None:
            call.process_log_id = create_process_log_enhanced(
                conn,
                self._evidence_id,
                tool,
                call.command_line,
                run_id=self._run_id,
                extractor_name=f"{self._extractor_name}:{tool}",
                extractor_version=self._extractor_version,
                log_file_path=self._run_dir,
                warnings_json=json.dumps(call.tool_details(), sort_keys=True, default=str),
            )

        if not self._write(write, f"The process_log row of the {tool} call could not be created"):
            call.process_log_id = None
        return call

    def records(self) -> List[Dict[str, Any]]:
        """The records of the calls, in the order they were started."""
        return [call.record() for call in self.calls]

    def _finish_row(self, call: ToolCall) -> None:
        if call.process_log_id is None:
            return

        def write(conn: sqlite3.Connection) -> None:
            finalize_process_log_enhanced(
                conn,
                call.process_log_id,
                exit_code=call.exit_code,
                stderr=call.stderr,
                warnings_json=json.dumps(call.tool_details(), sort_keys=True, default=str),
                status=call.status,
            )

        self._write(write, f"The process_log row of the {call.tool} call could not be finished")

    def _write(self, action: Callable[[sqlite3.Connection], None], failure: str) -> bool:
        """Run one write on a connection of the source and commit it."""
        if self._source is None:
            return False
        conn: Optional[sqlite3.Connection] = None
        owns = False
        try:
            conn, owns = self._source()
            if conn is None:
                if not self._no_connection_noted:
                    self._no_connection_noted = True
                    self._note(
                        "No evidence database connection: the calls of external programs "
                        "are recorded only in the manifest, not in process_log"
                    )
                return False
            action(conn)
            conn.commit()
            return True
        except Exception as exc:
            if conn is not None:
                # A write that was not committed is undone, so that a later
                # commit on a shared connection does not write it after the
                # note said it failed
                try:
                    conn.rollback()
                except Exception:
                    pass
            self._note(f"{failure}: {type(exc).__name__}: {exc}")
            return False
        finally:
            if owns and conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    def _note(self, note: str) -> None:
        LOGGER.warning(note)
        self.notes.append(note)


@dataclass
class StreamedRun:
    """How a program run by ``run_streamed`` ended."""

    exit_code: Optional[int]
    stderr: str
    cancelled: bool
    duration_seconds: float


# How often run_streamed asks is_cancelled() while the program writes
# nothing (seconds)
CANCEL_POLL_SECONDS = 0.2

# End of stdout, in the queue of the lines
_STDOUT_END = object()


def _end_process(process: subprocess.Popen, cancel_wait: float) -> None:
    """Terminate ``process``, kill it if it has not ended after
    ``cancel_wait`` seconds, and wait for it."""
    # Popen.terminate does nothing for a program that has ended
    try:
        process.terminate()
    except OSError:
        pass
    try:
        process.wait(timeout=cancel_wait)
    except subprocess.TimeoutExpired:
        try:
            process.kill()
        except OSError:
            pass
        process.wait()


def run_streamed(
    call: ToolCall,
    *,
    on_line: Callable[[str], None],
    is_cancelled: Callable[[], bool],
    cancel_wait: float = 10.0,
) -> StreamedRun:
    """Run the program of ``call``, hand every line of its stdout to
    ``on_line``, and finish the row of the call.

    stdout and stderr are each read by a thread of their own, so that a
    program that writes much of stderr does not block on a full pipe, and
    so that a cancel is seen also while the program writes nothing (#190):
    ``is_cancelled()`` is asked before every line and every
    ``CANCEL_POLL_SECONDS`` while no line comes, also after the program
    closed its stdout and until it has ended. ``on_line`` is called in the
    thread of the caller.

    - The program cannot be started: the row ends ``error`` without an exit
      code, and the exception is raised.
    - ``is_cancelled()``: the program is terminated, killed if it has not
      ended after ``cancel_wait`` seconds, and waited for; the row ends
      ``cancelled``. The program has ended when this returns.
    - An exception while reading (also from ``on_line``): the program is
      killed, the row ends ``error`` with what stopped it, the exception is
      raised.
    - Otherwise the row ends with the exit code and its status.
    """
    start_time = time.time()
    try:
        process = subprocess.Popen(
            call.command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
            env=clean_subprocess_env(),
        )
    except Exception as exc:
        call.finish(exit_code=None, stderr=f"{type(exc).__name__}: {exc}", status=ERROR)
        raise

    stderr_parts: List[str] = []

    def drain_stderr() -> None:
        try:
            stderr_parts.append(process.stderr.read())
        except Exception:
            pass

    lines: "queue.Queue[Any]" = queue.Queue()
    # An error of the read of stdout, raised in the thread of the caller
    stdout_errors: List[BaseException] = []

    def read_stdout() -> None:
        try:
            for line in process.stdout:
                lines.put(line)
        except Exception as exc:
            stdout_errors.append(exc)
        finally:
            lines.put(_STDOUT_END)

    stderr_thread = threading.Thread(target=drain_stderr, daemon=True)
    stderr_thread.start()
    stdout_thread = threading.Thread(target=read_stdout, daemon=True)
    stdout_thread.start()

    def stderr_text() -> str:
        return "".join(part for part in stderr_parts if isinstance(part, str))

    def join_readers() -> None:
        stdout_thread.join(timeout=5)
        stderr_thread.join(timeout=5)

    try:
        stdout_open = True
        while True:
            if is_cancelled():
                _end_process(process, cancel_wait)
                join_readers()
                call.finish(
                    exit_code=process.returncode,
                    stderr=stderr_text() or None,
                    status=CANCELLED,
                    details={"stopped": "terminated after Cancel"},
                )
                return StreamedRun(
                    process.returncode, stderr_text(), True, time.time() - start_time,
                )
            if not stdout_open:
                # stdout is closed: wait for the end of the program
                try:
                    process.wait(timeout=CANCEL_POLL_SECONDS)
                except subprocess.TimeoutExpired:
                    continue
                break
            try:
                line = lines.get(timeout=CANCEL_POLL_SECONDS)
            except queue.Empty:
                continue
            if line is _STDOUT_END:
                if stdout_errors:
                    raise stdout_errors[0]
                stdout_open = False
                continue
            on_line(line)
    except BaseException as exc:
        if process.poll() is None:
            process.kill()
            process.wait()
        join_readers()
        call.finish(
            exit_code=process.returncode,
            stderr=stderr_text() or None,
            status=ERROR,
            details={"stopped": f"terminated after an error ({type(exc).__name__}: {exc})"},
        )
        raise

    exit_code = process.wait()
    stdout_thread.join()
    stderr_thread.join()
    duration = time.time() - start_time
    call.finish(
        exit_code=exit_code,
        stderr=stderr_text() or None,
        status=status_of_exit(exit_code),
        details={"duration_seconds": round(duration, 2)},
    )
    return StreamedRun(exit_code, stderr_text(), False, duration)
